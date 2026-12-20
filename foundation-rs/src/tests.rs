use std::collections::BTreeMap;

use crate::client::{ServerNode, TopicClient};
use crate::domain::{
    EmissionMode, Epoch, EventId, FetchRange, GapReason, Policy, SeqNum, StreamEvent, StreamHealth,
    SyncAck, TimestampNs, TopicKey,
};
use crate::dst::{AdversarialNetwork, ChaosConfig, NetServerNode, SplitMix64};
use crate::net_fsm::{
    ConnGen, NetConfig, NetTopicMux, NodeInput, ProdNetNode, ReqId, SocketCmd, TopicState, WireMsg,
};
use crate::sheaf::{IntervalSet, WarmStore};

const fn topic(sym: &'static str) -> TopicKey {
    TopicKey {
        origin: "SZ",
        exchange: "SHFE",
        symbol: sym,
        kind: "tick",
    }
}

struct InMemoryWarmStore<P> {
    events: BTreeMap<(Epoch, TopicKey, SeqNum), StreamEvent<P>>,
}

impl<P: Clone> InMemoryWarmStore<P> {
    fn new() -> Self {
        Self {
            events: BTreeMap::new(),
        }
    }

    fn archive(&mut self, ev: StreamEvent<P>) {
        self.events
            .insert((ev.id.epoch, ev.id.topic, ev.id.seqnum), ev);
    }
}

impl<P: Clone> WarmStore<P> for InMemoryWarmStore<P> {
    fn read_range(&self, request: FetchRange) -> Vec<StreamEvent<P>> {
        let mut out = Vec::new();
        for s in request.start.0..=request.end.0 {
            if let Some(ev) = self.events.get(&(request.epoch, request.topic, SeqNum(s))) {
                out.push(ev.clone());
            }
        }
        out
    }

    fn coverage(&self, epoch: Epoch, topic: TopicKey) -> IntervalSet {
        let mut set = IntervalSet::new();
        for (e, t, seq) in self.events.keys() {
            if *e == epoch && *t == topic {
                set.insert(*seq, *seq);
            }
        }
        set
    }

    fn reclaim_verified(&mut self, ack: SyncAck) -> u64 {
        let keys: Vec<_> = self
            .events
            .keys()
            .filter(|(e, t, s)| *e == ack.epoch && *t == ack.topic && *s <= ack.verified_up_to)
            .copied()
            .collect();
        let count = u64::try_from(keys.len()).unwrap_or(0);
        for k in keys {
            self.events.remove(&k);
        }
        count
    }
}

fn drive_single_node(
    node: &mut ProdNetNode<i64>,
    net: &mut AdversarialNetwork<i64>,
    server: &NetServerNode<i64>,
    now_ns: i64,
    received: &mut Vec<i64>,
) {
    let inputs = net.poll_deliveries(now_ns);
    for inp in inputs {
        let step = node.step(now_ns, inp);
        for env in step.emitted {
            received.push(env.event.payload);
        }
        net.process_cmds(now_ns, step.cmds, server);
    }
    let tick_step = node.step(now_ns, NodeInput::Tick);
    for env in tick_step.emitted {
        received.push(env.event.payload);
    }
    net.process_cmds(now_ns, tick_step.cmds, server);
}

#[test]
fn sc121_baseline_freeze_apply_keep_receiving() {
    let t = topic("CU2505");
    let mut server = ServerNode::new(Epoch(1), t, 16, 16);
    let mut client = TopicClient::new(t, Policy::Ordered);

    let e1 = server.publish(TimestampNs(100), 10);
    let _e2 = server.publish(TimestampNs(200), 20);
    let e3 = server.publish(TimestampNs(300), 30);
    let e4 = server.publish(TimestampNs(400), 40);

    let s1 = client.on_event(e1);
    assert!(s1.action.as_ref().is_ok_and(Option::is_none));
    assert_eq!(s1.emitted.len(), 1);
    assert_eq!(s1.emitted[0].mode, EmissionMode::Live);

    // Drop e2, deliver e3 -> client buffers e3 and requests FetchRange [2, 2]
    let s3 = client.on_event(e3);
    assert_eq!(s3.emitted.len(), 0);
    let fetch_req = s3.action.expect("ok").expect("fetch range");
    assert_eq!(fetch_req.start, SeqNum(2));
    assert_eq!(fetch_req.end, SeqNum(2));

    // Keep receiving e4 while gap is open
    let s4 = client.on_event(e4);
    assert_eq!(s4.emitted.len(), 0);

    // Apply fetch reply for [2, 2] -> drains 2, 3, 4 in order
    let reply = server.fetch(fetch_req);
    let sr = client.on_fetch_reply(reply);
    assert!(sr.action.as_ref().is_ok_and(Option::is_none));
    let payloads: Vec<i64> = sr.emitted.iter().map(|e| e.event.payload).collect();
    assert_eq!(payloads, vec![20, 30, 40]);
    assert_eq!(sr.emitted[0].mode, EmissionMode::ReplayHistorical);
    assert_eq!(sr.emitted[1].mode, EmissionMode::ReplayHistorical);
    assert_eq!(sr.emitted[2].mode, EmissionMode::ReplayFrontier);
}

#[test]
fn floor1_policy_trichotomy() {
    let t = topic("AL2505");

    // 1. LatestOnly: skips gaps, rejects stale, never requests fetch
    let mut latest = TopicClient::new(t, Policy::LatestOnly);
    let ev1 = StreamEvent {
        id: EventId {
            epoch: Epoch(1),
            topic: t,
            seqnum: SeqNum(1),
        },
        ts_ns: TimestampNs(10),
        payload: 100,
    };
    let ev5 = StreamEvent {
        id: EventId {
            epoch: Epoch(1),
            topic: t,
            seqnum: SeqNum(5),
        },
        ts_ns: TimestampNs(50),
        payload: 500,
    };
    let ev3 = StreamEvent {
        id: EventId {
            epoch: Epoch(1),
            topic: t,
            seqnum: SeqNum(3),
        },
        ts_ns: TimestampNs(30),
        payload: 300,
    };
    assert_eq!(latest.on_event(ev1).emitted[0].event.payload, 100);
    let s5 = latest.on_event(ev5);
    assert!(s5.action.as_ref().is_ok_and(Option::is_none));
    assert_eq!(s5.emitted[0].event.payload, 500);
    assert_eq!(latest.on_event(ev3).emitted.len(), 0);

    // 2. Unordered: 100k gap + deduplication
    let mut unordered = TopicClient::new(t, Policy::Unordered);
    let u1 = StreamEvent {
        id: EventId {
            epoch: Epoch(1),
            topic: t,
            seqnum: SeqNum(1),
        },
        ts_ns: TimestampNs(10),
        payload: 1,
    };
    let u100k = StreamEvent {
        id: EventId {
            epoch: Epoch(1),
            topic: t,
            seqnum: SeqNum(100_001),
        },
        ts_ns: TimestampNs(100),
        payload: 100_001,
    };
    assert_eq!(unordered.on_event(u1).emitted.len(), 1);
    let su = unordered.on_event(u100k.clone());
    assert!(su.action.as_ref().is_ok_and(Option::is_none));
    assert_eq!(su.emitted[0].event.payload, 100_001);
    assert_eq!(unordered.on_event(u100k).emitted.len(), 0);

    // 3. Ordered: ReplayFrontier on recovery
    let mut server = ServerNode::new(Epoch(1), t, 8, 8);
    let mut ordered = TopicClient::new(t, Policy::Ordered);
    let o1 = server.publish(TimestampNs(10), 1);
    let _o2 = server.publish(TimestampNs(20), 2);
    let o3 = server.publish(TimestampNs(30), 3);
    assert_eq!(ordered.on_event(o1).emitted[0].mode, EmissionMode::Live);
    let req = ordered.on_event(o3).action.expect("ok").expect("fetch");
    let sr = ordered.on_fetch_reply(server.fetch(req));
    assert_eq!(sr.emitted[0].mode, EmissionMode::ReplayHistorical);
    assert_eq!(sr.emitted[1].mode, EmissionMode::ReplayFrontier);
}

#[test]
fn tier1_eviction_vs_tier2_warm_store_and_heartbeat_tail_drop() {
    let t = topic("ZN2505");

    // Tier-1 only: eviction triggers GapReason::Evicted
    let mut ram_only = ServerNode::new(Epoch(1), t, 2, 2); // capacity = 4
    for i in 1..=8_i64 {
        ram_only.publish(TimestampNs(i * 10), i);
    }
    assert_eq!(ram_only.ram_first(), Some(SeqNum(5)));
    let mut client = TopicClient::new(t, Policy::Ordered);
    let hb = ram_only.heartbeat(TimestampNs(90));
    let req = client.on_heartbeat(hb).action.expect("ok").expect("fetch");
    let reply = ram_only.fetch(req);
    let step = client.on_fetch_reply(reply);
    assert_eq!(step.action.unwrap_err().reason, GapReason::Evicted);

    // Tier-2 WarmStore: seamless deep-outage recovery + uncovered_within
    let mut store = Box::new(InMemoryWarmStore::new());
    let mut tiered = ServerNode::new(Epoch(1), t, 2, 2);
    for i in 1..=8_i64 {
        let ev = tiered.publish(TimestampNs(i * 10), i);
        if i <= 6 {
            store.archive(ev);
        }
    }
    let cov = store.coverage(Epoch(1), t);
    assert_eq!(
        cov.uncovered_within(SeqNum(1), SeqNum(8)),
        vec![(SeqNum(7), SeqNum(8))]
    );
    tiered.attach_warm_store(store);

    let mut client2 = TopicClient::new(t, Policy::Ordered);
    let req2 = client2
        .on_heartbeat(tiered.heartbeat(TimestampNs(90)))
        .action
        .expect("ok")
        .expect("fetch");
    let reply2 = tiered.fetch(req2);
    assert_eq!(reply2.events.len(), 8);
    let step2 = client2.on_fetch_reply(reply2);
    assert!(step2.action.as_ref().is_ok_and(Option::is_none));
    let got: Vec<i64> = step2.emitted.iter().map(|e| e.event.payload).collect();
    assert_eq!(got, vec![1, 2, 3, 4, 5, 6, 7, 8]);
}

#[test]
fn two_hop_sz_to_sgp_relay_preserves_event_id() {
    let t = topic("AU2506");
    let mut sz = ServerNode::new(Epoch(7), t, 8, 8);
    let mut relay_client = TopicClient::new(t, Policy::Ordered);
    let mut sgp = ServerNode::new(Epoch(7), t, 8, 8);
    let mut downstream = TopicClient::new(t, Policy::Ordered);

    for i in 1..=5_i64 {
        let ev = sz.publish(TimestampNs(i * 100), i * 10);
        let step = relay_client.on_event(ev);
        for env in step.emitted {
            sgp.ingest_forwarded(env.event.clone());
            let dstep = downstream.on_event(env.event);
            assert_eq!(dstep.emitted[0].event.id.epoch, Epoch(7));
            assert_eq!(
                dstep.emitted[0].event.id.seqnum,
                SeqNum(u64::try_from(i).unwrap_or(0))
            );
        }
    }
    assert_eq!(sgp.head_seq(), Some(SeqNum(5)));
    assert_eq!(downstream.delivered_up_to(), Some(SeqNum(5)));
}

#[test]
fn net_topic_mux_head_of_line_isolation() {
    let t_a = topic("CU2505");
    let t_b = topic("AL2505");
    let cfg = NetConfig::default();

    let mut server = NetServerNode::new();
    server.register_topic(ServerNode::new(Epoch(1), t_a, 16, 16));
    server.register_topic(ServerNode::new(Epoch(1), t_b, 16, 16));

    let mut mux = NetTopicMux::new(cfg);
    mux.register(t_a, Policy::Ordered, None);
    mux.register(t_b, Policy::Ordered, None);

    let step0 = mux.step(0, NodeInput::Tick);
    let SocketCmd::Connect { conn } = step0.cmds[0] else {
        panic!("expected connect");
    };
    let step1 = mux.step(10, NodeInput::ConnectOk { conn });
    for cmd in step1.cmds {
        if let SocketCmd::Send(req) = cmd
            && let Some(msg) = server.handle_req(req)
        {
            let _ = mux.step(20, NodeInput::Wire(msg));
        }
    }
    assert_eq!(mux.overall_health(), StreamHealth::Healthy);

    // Publish 2 events on A (drop #1 so A enters CatchingUp) and 2 events on B (deliver both)
    let _a1 = server.publish(t_a, TimestampNs(100), 1).unwrap();
    let a2 = server.publish(t_a, TimestampNs(200), 2).unwrap();
    let b1 = server.publish(t_b, TimestampNs(100), 10).unwrap();
    let b2 = server.publish(t_b, TimestampNs(200), 20).unwrap();

    let sa = mux.step(30, NodeInput::Wire(WireMsg::Event { conn, event: a2 }));
    assert_ne!(sa.cmds.len(), 0);
    assert_eq!(mux.topic_state(t_a), Some(TopicState::CatchingUp));
    assert_eq!(mux.topic_state(t_b), Some(TopicState::Live));

    // Topic B continues streaming Live while Topic A is CatchingUp!
    let sb1 = mux.step(40, NodeInput::Wire(WireMsg::Event { conn, event: b1 }));
    let sb2 = mux.step(50, NodeInput::Wire(WireMsg::Event { conn, event: b2 }));
    assert_eq!(sb1.emitted[0].event.payload, 10);
    assert_eq!(sb2.emitted[0].event.payload, 20);
    assert_eq!(mux.health(t_b), Some(StreamHealth::Healthy));
    assert_eq!(mux.health(t_a), Some(StreamHealth::Syncing));
    assert_eq!(mux.overall_health(), StreamHealth::Syncing);
}

#[test]
fn zombie_conngen_blackhole_ttl_fetch_retry_and_burst_flood() {
    let t = topic("RB2505");
    let cfg = NetConfig {
        liveness_ttl_ns: 100,
        fetch_timeout_ns: 40,
        max_fetch_retries: 1,
        max_pending_events: 16,
        ..NetConfig::default()
    };
    assert!(cfg.validate().is_ok());

    let mut node = ProdNetNode::new(cfg, t, Policy::Ordered);
    let s0 = node.step(0, NodeInput::Tick);
    let SocketCmd::Connect { conn: conn1 } = s0.cmds[0] else {
        panic!("expected connect");
    };
    let s1 = node.step(10, NodeInput::ConnectOk { conn: conn1 });
    let sub_req = match &s1.cmds[0] {
        SocketCmd::Send(r) => *r,
        _ => panic!("expected subscribe"),
    };
    let mut server = NetServerNode::new();
    server.register_topic(ServerNode::new(Epoch(1), t, 64, 128));
    let sub_ack = server.handle_req(sub_req).unwrap();
    let _ = node.step(20, NodeInput::Wire(sub_ack));
    assert_eq!(node.health(), StreamHealth::Healthy);

    // 1. Zombie ConnGen ignored in O(1)
    let zombie = WireMsg::Event {
        conn: ConnGen(999),
        event: StreamEvent {
            id: EventId {
                epoch: Epoch(1),
                topic: t,
                seqnum: SeqNum(1),
            },
            ts_ns: TimestampNs(10),
            payload: 999,
        },
    };
    let sz = node.step(25, NodeInput::Wire(zombie));
    assert_eq!(sz.emitted.len(), 0);

    // 2. 5,000-event burst flood with seq #1 missing -> pending_len strictly <= 16
    let _e1 = server.publish(t, TimestampNs(1), 1).unwrap();
    for i in 2..=5_001_i64 {
        let ev = server.publish(t, TimestampNs(i), i).unwrap();
        let _ = node.step(
            30,
            NodeInput::Wire(WireMsg::Event {
                conn: conn1,
                event: ev,
            }),
        );
        assert!(node.pending_len() <= 16);
    }
    assert_eq!(node.topic_state(), TopicState::CatchingUp);

    // 3. Stale ReqId ignored
    let stale = WireMsg::FetchReply {
        conn: conn1,
        req_id: ReqId(999_999),
        reply: server.topic(t).unwrap().fetch(FetchRange {
            epoch: Epoch(1),
            topic: t,
            start: SeqNum(1),
            end: SeqNum(10),
        }),
    };
    assert_eq!(node.step(65, NodeInput::Wire(stale)).emitted.len(), 0);

    // 4. Fetch timeout -> retry -> exhaust -> ForceReconnect (Close)
    // The 2nd timeout is backed off to 2 * 40 ns (S2); the stale rx at 65 keeps the TTL away.
    let r1 = node.step(80, NodeInput::Tick);
    assert!(matches!(r1.cmds.first(), Some(SocketCmd::Send(_))));
    let r2 = node.step(160, NodeInput::Tick);
    assert!(matches!(r2.cmds.first(), Some(SocketCmd::Close { .. })));

    // 5. Blackhole TTL rescue on fresh connection
    let s_disc = node.step(10_000_000_000, NodeInput::Tick);
    let SocketCmd::Connect { conn: conn2 } = s_disc.cmds[0] else {
        panic!("expected reconnect");
    };
    let _ = node.step(10_000_000_010, NodeInput::ConnectOk { conn: conn2 });
    let ttl_step = node.step(10_000_000_200, NodeInput::Tick);
    assert!(matches!(
        ttl_step.cmds.first(),
        Some(SocketCmd::Close { conn }) if *conn == conn2
    ));
}

#[test]
fn dst_1000_seed_single_stream_chaos_full_recovery() {
    let t = topic("CU2505");
    let cfg = NetConfig {
        connect_timeout_ns: 100_000_000,
        liveness_ttl_ns: 500_000_000,
        base_backoff_ns: 10_000_000,
        max_backoff_ns: 100_000_000,
        fetch_timeout_ns: 100_000_000,
        max_fetch_retries: 2,
        max_fetch_chunk: 8,
        max_pending_events: 16,
    };

    for seed in 1..=1_000_u64 {
        let mut server = NetServerNode::new();
        server.register_topic(ServerNode::new(Epoch(1), t, 16, 16));
        let mut net = AdversarialNetwork::new(seed, ChaosConfig::default());
        let mut node = ProdNetNode::new(cfg, t, Policy::Ordered);
        let mut received = Vec::new();
        let mut now_ns = 0_i64;

        for i in 1..=25_i64 {
            now_ns += 20_000_000;
            let ev = server.publish(t, TimestampNs(i * 100), i).unwrap();
            net.broadcast_event(now_ns, ev);
            if i % 5 == 0
                && let Some(hb) = server.heartbeat(t, TimestampNs(i * 100))
            {
                net.broadcast_heartbeat(now_ns, hb);
            }
            drive_single_node(&mut node, &mut net, &server, now_ns, &mut received);
        }

        // Heal phase: lossless network + periodic heartbeats until fully caught up
        net.set_chaos(ChaosConfig::lossless());
        for _ in 0..80 {
            now_ns += 30_000_000;
            if let Some(hb) = server.heartbeat(t, TimestampNs(now_ns)) {
                net.broadcast_heartbeat(now_ns, hb);
            }
            drive_single_node(&mut node, &mut net, &server, now_ns, &mut received);
            if received.len() == 25 && node.health() == StreamHealth::Healthy {
                break;
            }
        }

        let expected: Vec<i64> = (1..=25).collect();
        assert_eq!(
            received,
            expected,
            "seed {seed} failed full recovery: state={:?}, health={:?}, delivered={:?}, pending={:?}, conn={:?}",
            node.topic_state(),
            node.health(),
            node.delivered_up_to(),
            node.pending_seqs(),
            node.active_conn()
        );
    }
}

#[test]
fn dst_200_seed_eviction_and_epoch_restart_chaos() {
    let t = topic("NI2505");
    let cfg = NetConfig {
        connect_timeout_ns: 50_000_000,
        liveness_ttl_ns: 300_000_000,
        base_backoff_ns: 10_000_000,
        max_backoff_ns: 50_000_000,
        fetch_timeout_ns: 60_000_000,
        max_fetch_retries: 1,
        max_fetch_chunk: 4,
        max_pending_events: 16,
    };

    for seed in 1..=200_u64 {
        let mut rng = SplitMix64::new(seed);
        let mut server = NetServerNode::new();
        server.register_topic(ServerNode::new(Epoch(1), t, 2, 2)); // RAM cap = 4
        let mut net = AdversarialNetwork::new(seed, ChaosConfig::default());
        let mut node = ProdNetNode::new(cfg, t, Policy::Ordered);
        let mut received = Vec::new();
        let mut now_ns = 0_i64;

        // Publish 12 events (evicts 1..=8) while network is chaotic
        for i in 1..=12_i64 {
            now_ns += 20_000_000;
            let ev = server.publish(t, TimestampNs(i * 100), i).unwrap();
            if rng.chance_bps(5_000) {
                net.broadcast_event(now_ns, ev);
            }
            drive_single_node(&mut node, &mut net, &server, now_ns, &mut received);
        }

        // Heal and allow either full recovery (if client saw early events) or Faulted(Evicted)
        net.set_chaos(ChaosConfig::lossless());
        for _ in 0..40 {
            now_ns += 20_000_000;
            if let Some(hb) = server.heartbeat(t, TimestampNs(now_ns)) {
                net.broadcast_heartbeat(now_ns, hb);
            }
            drive_single_node(&mut node, &mut net, &server, now_ns, &mut received);
        }

        // Now server restarts epoch -> Epoch(2), operator resets client if needed
        server.topic_mut(t).unwrap().restart_epoch(Epoch(2));
        node.operator_reset(Some(Epoch(2)), None);
        let mut epoch2_received = Vec::new();
        for i in 1..=6_i64 {
            now_ns += 20_000_000;
            let ev = server
                .publish(t, TimestampNs(10_000 + i * 100), i * 10)
                .unwrap();
            net.broadcast_event(now_ns, ev);
            drive_single_node(&mut node, &mut net, &server, now_ns, &mut epoch2_received);
        }
        for _ in 0..30 {
            now_ns += 20_000_000;
            if let Some(hb) = server.heartbeat(t, TimestampNs(now_ns)) {
                net.broadcast_heartbeat(now_ns, hb);
            }
            drive_single_node(&mut node, &mut net, &server, now_ns, &mut epoch2_received);
            if epoch2_received.len() == 6 {
                break;
            }
        }
        assert_eq!(
            epoch2_received,
            vec![10, 20, 30, 40, 50, 60],
            "seed {seed} failed epoch 2 recovery"
        );
    }
}
