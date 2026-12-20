//! V2 recovery rules and direct measurements of both strategy callbacks.
use foundation_rs::{
    ConnGen, EmissionMode, Envelope, Epoch, EventId, FetchRange, FetchReply, Heartbeat, NetConfig,
    NodeInput, NodeStep, Policy, ProdNetNode, ReqId, SeqNum, SignalModel, SignalProcessor,
    SocketCmd, StreamEvent, StreamHealth, TimestampNs, TopicClient, TopicKey, WireMsg, WireReq,
};

const BTC: TopicKey = TopicKey {
    origin: "SGP",
    exchange: "BINANCE",
    symbol: "BTC/USDT:USDT",
    kind: "TRADE",
};
const ETH: TopicKey = TopicKey {
    symbol: "ETH/USDT:USDT",
    ..BTC
};
const CONN: ConnGen = ConnGen(1);
const EPOCH: Epoch = Epoch(1);
type Node = ProdNetNode<u64>;
type Event = StreamEvent<u64>;
type Request = (ReqId, FetchRange);

fn event(seq: u64) -> Event {
    Event {
        id: EventId {
            epoch: EPOCH,
            topic: BTC,
            seqnum: SeqNum(seq),
        },
        ts_ns: TimestampNs(i64::try_from(seq).unwrap() * 100),
        payload: seq,
    }
}

fn start(policy: Policy, cursor: Option<SeqNum>) -> Node {
    let cfg = NetConfig::default();
    let mut node = match cursor {
        Some(n) => Node::with_cursor(cfg, BTC, policy, EPOCH, n),
        None => Node::new(cfg, BTC, policy),
    };
    let _ = node.step(0, NodeInput::Tick);
    let open = node.step(1, NodeInput::ConnectOk { conn: CONN });
    let SocketCmd::Send(WireReq::Subscribe { req_id, .. }) = open.cmds[0] else {
        panic!("expected subscribe")
    };
    let ack = node.step(
        2,
        NodeInput::Wire(WireMsg::SubAck {
            conn: CONN,
            req_id,
            topic: BTC,
            epoch: EPOCH,
            head_seq: cursor,
        }),
    );
    assert_eq!(ack.health, StreamHealth::Healthy);
    node
}

fn live(node: &mut Node, seq: u64, now: i64) -> NodeStep<u64> {
    node.step(
        now,
        NodeInput::Wire(WireMsg::Event {
            conn: CONN,
            event: event(seq),
        }),
    )
}

fn request(step: &NodeStep<u64>) -> Request {
    assert_eq!(step.emitted.len(), 0);
    assert_eq!(step.cmds.len(), 1);
    let SocketCmd::Send(WireReq::Fetch { req_id, range, .. }) = step.cmds[0] else {
        panic!("expected fetch")
    };
    (req_id, range)
}

fn respond(
    node: &mut Node,
    now: i64,
    (req_id, range): Request,
    events: Vec<Event>,
) -> NodeStep<u64> {
    let reply = FetchReply {
        topic: range.topic,
        epoch: range.epoch,
        start: range.start,
        end: range.end,
        available_first: Some(SeqNum(1)),
        events,
    };
    node.step(
        now,
        NodeInput::Wire(WireMsg::FetchReply {
            conn: CONN,
            req_id,
            reply,
        }),
    )
}

#[test]
fn original_recovery_sequence_has_one_frontier() {
    let mut node = start(Policy::Ordered, Some(SeqNum(99)));
    assert_eq!(live(&mut node, 100, 3).emitted.len(), 1);
    let gap = request(&live(&mut node, 103, 4));
    assert_eq!((gap.1.start, gap.1.end), (SeqNum(101), SeqNum(102)));
    for n in [104, 105] {
        let pending = live(&mut node, n, i64::try_from(n).unwrap());
        assert!(pending.cmds.is_empty() && pending.emitted.is_empty());
    }
    assert_eq!(node.delivered_up_to(), Some(SeqNum(100)));
    let end = respond(&mut node, 106, gap, vec![event(101), event(102)]);
    assert_eq!(end.health, StreamHealth::Healthy);
    assert_eq!(
        end.emitted
            .iter()
            .map(|e| e.event.payload)
            .collect::<Vec<_>>(),
        vec![101, 102, 103, 104, 105]
    );
    assert!(
        end.emitted[..4]
            .iter()
            .all(|e| e.mode == EmissionMode::ReplayHistorical)
    );
    assert_eq!(end.emitted[4].mode, EmissionMode::ReplayFrontier);
}

#[test]
fn unordered_network_preserves_late_unique_event() {
    let mut node = start(Policy::Unordered, None);
    let trace = [1, 3, 2];
    let mut observed = Vec::new();
    for (now, n) in (3..).zip(trace) {
        observed.extend(
            live(&mut node, n, now)
                .emitted
                .into_iter()
                .map(|e| e.event.payload),
        );
    }
    assert_eq!(
        observed,
        trace,
        "health={:?} duplicates={}",
        node.health(),
        node.telemetry().duplicates_dropped
    );
}

#[test]
fn unordered_sync_control_preserves_late_unique_event() {
    let mut client = TopicClient::new(BTC, Policy::Unordered);
    for n in [1, 3, 2] {
        assert_eq!(client.on_event(event(n)).emitted.len(), 1);
    }
    assert_eq!(client.on_event(event(2)).emitted.len(), 0);
}

fn reject_mismatched_id(topic: TopicKey, epoch: Epoch) {
    let mut node = start(Policy::Ordered, None);
    let _ = live(&mut node, 1, 3);
    let req = request(&live(&mut node, 3, 4));
    let mut alien = event(2);
    alien.id.topic = topic;
    alien.id.epoch = epoch;
    let result = respond(&mut node, 5, req, vec![alien]);
    assert!(
        result.emitted.is_empty(),
        "cursor={:?} result={result:?}",
        node.delivered_up_to()
    );
    assert_ne!(result.health, StreamHealth::Healthy);
    assert_eq!(node.delivered_up_to(), Some(SeqNum(1)));
}

#[test]
fn reject_wrong_topic_inside_repair() {
    reject_mismatched_id(ETH, EPOCH);
}

#[test]
fn reject_wrong_epoch_inside_repair() {
    reject_mismatched_id(BTC, Epoch(2));
}

#[test]
fn fault_must_not_advance_cursor_beyond_emissions() {
    let mut node = start(Policy::Ordered, None);
    let _ = live(&mut node, 1, 3);
    let req = request(&live(&mut node, 4, 4));
    let mut bad = event(3);
    bad.ts_ns = TimestampNs(150);
    let result = respond(&mut node, 5, req, vec![event(2), bad]);
    assert_eq!(result.health, StreamHealth::Faulted);
    assert_eq!(
        node.delivered_up_to(),
        Some(
            result
                .emitted
                .last()
                .map_or(SeqNum(1), |e| e.event.id.seqnum)
        ),
        "emitted in failing step={:?}",
        result.emitted
    );
}

#[test]
fn ordered_does_not_ignore_head_seen_during_recovery() {
    let mut node = start(Policy::Ordered, None);
    let _ = live(&mut node, 1, 3);
    let req = request(&live(&mut node, 3, 4));
    let hb = Heartbeat {
        epoch: EPOCH,
        topic: BTC,
        head_seq: Some(SeqNum(9)),
        ts_ns: TimestampNs(900),
    };
    let _ = node.step(5, NodeInput::Wire(WireMsg::Heartbeat { conn: CONN, hb }));
    let end = respond(&mut node, 6, req, vec![event(2)]);
    assert_ne!(
        end.health,
        StreamHealth::Healthy,
        "announced=9 cursor={:?} cmds={:?}",
        node.delivered_up_to(),
        end.cmds
    );
}

#[test]
fn synchronous_client_limits_overlapping_requests() {
    let mut client = TopicClient::new(BTC, Policy::Ordered);
    let _ = client.on_event(event(1));
    let requested: Vec<_> = [4, 5, 6]
        .into_iter()
        .filter_map(|n| client.on_event(event(n)).action.unwrap())
        .collect();
    assert_eq!(requested.len(), 1, "requested={requested:?}");
}

#[test]
fn synchronous_client_checks_topic() {
    let mut client = TopicClient::new(BTC, Policy::Ordered);
    let mut wrong = event(1);
    wrong.id.topic = ETH;
    assert_eq!(client.on_event(wrong).emitted.len(), 0);
}

#[test]
fn partial_reply_does_not_release_part_of_the_requested_window() {
    let mut node = start(Policy::Ordered, None);
    let _ = live(&mut node, 1, 3);
    let req = request(&live(&mut node, 4, 4));
    assert_eq!((req.1.start, req.1.end), (SeqNum(2), SeqNum(3)));
    let result = respond(&mut node, 5, req, vec![event(2)]);
    assert!(
        result.emitted.is_empty(),
        "cursor={:?} result={result:?}",
        node.delivered_up_to()
    );
}

#[test]
fn repeated_empty_success_does_not_retry_without_limit() {
    let mut node = start(Policy::Ordered, None);
    let _ = live(&mut node, 1, 3);
    let mut req = request(&live(&mut node, 3, 4));
    for now in 5..105 {
        let result = respond(&mut node, now, req, vec![]);
        if result.health != StreamHealth::Syncing || result.cmds.is_empty() {
            return;
        }
        req = request(&result);
    }
    panic!(
        "100 empty replies, health={:?} requests={} retries={}",
        node.health(),
        node.telemetry().fetch_chunks_sent,
        node.telemetry().fetch_retries
    );
}

#[derive(Default)]
struct Recorder {
    updated: Vec<u64>,
    evaluated: Vec<u64>,
}

impl SignalModel<u64> for Recorder {
    type Signal = Vec<u64>;

    fn update_state(&mut self, input: &Envelope<u64>) -> bool {
        self.updated.push(input.event.payload);
        true
    }

    fn evaluate_signal(&mut self, input: &Envelope<u64>) -> Self::Signal {
        self.evaluated.push(input.event.id.seqnum.0);
        self.updated.clone()
    }
}

fn fetch(step: &NodeStep<u64>) -> Request {
    let [SocketCmd::Send(WireReq::Fetch { req_id, range, .. })] = step.cmds.as_slice() else {
        panic!("expected exactly one repair command")
    };
    (*req_id, *range)
}

fn gap_with_pending(pending: &[u64]) -> (Node, SignalProcessor<Recorder>, Request) {
    let mut node = start(Policy::Ordered, Some(SeqNum(100)));
    let mut processor = SignalProcessor::new(Recorder::default());
    for n in [101, 102] {
        let step = live(&mut node, n, i64::try_from(n).unwrap());
        assert!(processor.on_step(&step, &node, true).unwrap().is_some());
    }
    let first = live(&mut node, pending[0], 105);
    let req = request(&first);
    assert_eq!((req.1.start, req.1.end), (SeqNum(103), SeqNum(104)));
    assert_eq!(processor.on_step(&first, &node, true), Ok(None));
    for (time, &seq) in (106..).zip(&pending[1..]) {
        let step = live(&mut node, seq, time);
        assert!(step.emitted.is_empty() && step.cmds.is_empty());
        assert_eq!(processor.on_step(&step, &node, true), Ok(None));
    }
    assert_eq!(processor.model().updated, [101, 102]);
    assert_eq!(processor.model().evaluated, [101, 102]);
    assert_eq!(node.delivered_up_to(), Some(SeqNum(102)));
    assert_eq!(node.current_head(), None);
    (node, processor, req)
}

#[test]
fn update_every_row_and_evaluate_only_the_current_head() {
    for pending in [
        vec![105, 106, 107],
        vec![105, 107, 106, 105, 107, 108],
        vec![105, 107],
    ] {
        let (mut node, mut processor, req) = gap_with_pending(&pending);
        let target = *pending.last().unwrap();
        let mut step = respond(
            &mut node,
            200,
            req,
            vec![event(104), event(103), event(104)],
        );
        if !pending.contains(&106) {
            assert_eq!(step.health, StreamHealth::Syncing);
            assert_eq!(processor.on_step(&step, &node, true), Ok(None));
            assert_eq!(processor.model().evaluated, [101, 102]);
            let next = fetch(&step);
            assert_eq!((next.1.start, next.1.end), (SeqNum(106), SeqNum(106)));
            step = respond(&mut node, 201, next, vec![event(106)]);
        }
        let wanted: Vec<_> = (101..=target).collect();
        assert_eq!(
            processor.on_step(&step, &node, true),
            Ok(Some(wanted.clone()))
        );
        assert_eq!(processor.on_step(&step, &node, true), Ok(None));
        let duplicate = respond(&mut node, 202, req, vec![event(103), event(104)]);
        assert_eq!(processor.on_step(&duplicate, &node, true), Ok(None));
        assert_eq!(processor.model().updated, wanted);
        assert_eq!(processor.model().evaluated, [101, 102, target]);
    }
}

#[test]
fn higher_heartbeat_waits_until_109_and_ignores_older_announcements() {
    let (mut node, mut processor, req) = gap_with_pending(&[105, 106, 107]);
    for n in [109, 106] {
        let hb = Heartbeat {
            topic: BTC,
            epoch: EPOCH,
            ts_ns: TimestampNs(150),
            head_seq: Some(SeqNum(n)),
        };
        let step = node.step(150, NodeInput::Wire(WireMsg::Heartbeat { conn: CONN, hb }));
        assert_eq!(step.cmds, []);
    }
    let first = respond(&mut node, 200, req, vec![event(103), event(104)]);
    assert_eq!(processor.on_step(&first, &node, true), Ok(None));
    assert_eq!(processor.model().evaluated, [101, 102]);
    let next = fetch(&first);
    assert_eq!((next.1.start, next.1.end), (SeqNum(108), SeqNum(109)));
    let last = respond(&mut node, 201, next, vec![event(108), event(109)]);
    assert_eq!(
        processor.on_step(&last, &node, true),
        Ok(Some((101..=109).collect()))
    );
    assert_eq!(processor.model().evaluated, [101, 102, 109]);
}

#[test]
fn late_live_fills_the_gap_but_superseded_and_stale_batches_cannot_signal() {
    let (mut node, mut processor, req) = gap_with_pending(&[105, 106, 107]);
    assert_eq!(live(&mut node, 104, 200).emitted, []);
    let repaired = live(&mut node, 103, 201);
    assert_eq!(node.current_head(), Some(event(107).id));
    let newer = live(&mut node, 108, 202);
    assert_eq!(processor.on_step(&repaired, &node, true), Ok(None));
    assert_eq!(processor.on_step(&newer, &node, false), Ok(None));
    let duplicate = respond(&mut node, 203, req, vec![event(103), event(104)]);
    assert_eq!(processor.on_step(&duplicate, &node, true), Ok(None));
    assert_eq!(processor.model().evaluated, [101, 102]);
    let latest = live(&mut node, 109, 204);
    assert_eq!(
        processor.on_step(&latest, &node, true),
        Ok(Some((101..=109).collect()))
    );
    assert_eq!(processor.model().evaluated, [101, 102, 109]);
}

#[test]
fn bounded_pending_loss_is_refetched_before_evaluation() {
    let pending: Vec<_> = (105..=2102).collect();
    let (mut node, mut processor, mut req) = gap_with_pending(&pending);
    assert!(node.pending_len() <= NetConfig::default().max_pending_events);
    for time in 3000..3100 {
        let events = (req.1.start.0..=req.1.end.0).map(event).collect();
        let step = respond(&mut node, time, req, events);
        let decision = processor.on_step(&step, &node, true).unwrap();
        if step.health == StreamHealth::Healthy {
            assert_eq!(decision, Some((101..=2102).collect()));
            assert_eq!(processor.model().evaluated, [101, 102, 2102]);
            return;
        }
        assert_eq!(decision, None);
        req = fetch(&step);
    }
    panic!("recovery did not converge")
}

#[test]
fn sample_freshness_after_the_fold_and_never_retry_an_expired_batch() {
    use std::cell::Cell;

    struct SlowModel<'a>(&'a Cell<i64>);

    impl SignalModel<u64> for SlowModel<'_> {
        type Signal = u64;

        fn update_state(&mut self, _: &Envelope<u64>) -> bool {
            self.0.set(self.0.get() + 10);
            true
        }

        fn evaluate_signal(&mut self, input: &Envelope<u64>) -> u64 {
            input.event.id.seqnum.0
        }
    }

    let mut node = start(Policy::Ordered, Some(SeqNum(100)));
    let now = Cell::new(10_400);
    let mut processor = SignalProcessor::with_cursor(SlowModel(&now), event(100).id);
    let req = request(&live(&mut node, 103, 103));
    let _ = live(&mut node, 104, 104);
    let step = respond(&mut node, 105, req, vec![event(101), event(102)]);
    let mut checks = vec![];
    let result = processor.on_step_if_fresh(&step, &node, |tail| {
        checks.push((tail.event.id.seqnum, now.get()));
        (0..=30).contains(&(now.get() - tail.event.ts_ns.0))
    });
    assert_eq!(checks, [(SeqNum(104), 10_440)]);
    assert_eq!(result, Ok(None));
    assert_eq!(processor.on_step(&step, &node, true), Ok(None));
    let newer = live(&mut node, 105, 106);
    assert_eq!(processor.on_step(&newer, &node, true), Ok(Some(105)));
}

#[test]
fn lean_recovery_vectors() {
    let cases = include_str!("../../proofs/cases.csv");
    assert_eq!(cases.lines().count(), 256);
    for line in cases.lines() {
        let fields: Vec<u64> = line.split(',').map(|v| v.parse().unwrap()).collect();
        let &[mask, heartbeat_flag, fresh, head, expected] = fields.as_slice() else {
            panic!("bad oracle case {line}")
        };
        let mut pending = vec![105];
        pending.extend(
            (0..6)
                .rev()
                .filter(|bit| mask & (1 << bit) != 0)
                .map(|bit| 106 + bit),
        );
        let (mut node, mut processor, mut req) = gap_with_pending(&pending);
        if heartbeat_flag == 1 {
            let hb = Heartbeat {
                topic: BTC,
                epoch: EPOCH,
                head_seq: Some(SeqNum(112)),
                ts_ns: TimestampNs(240),
            };
            let step = node.step(240, NodeInput::Wire(WireMsg::Heartbeat { conn: CONN, hb }));
            assert!(step.emitted.is_empty() && step.cmds.is_empty());
        }
        for now in 300..310 {
            let rows = (req.1.start.0..=req.1.end.0).map(event).collect();
            let step = respond(&mut node, now, req, rows);
            let result = processor.on_step(&step, &node, fresh == 1).unwrap();
            assert_eq!(processor.on_step(&step, &node, true), Ok(None));
            if step.cmds.is_empty() {
                break;
            }
            assert!(result.is_none());
            req = fetch(&step);
        }
        assert_eq!(node.current_head(), Some(event(head).id), "{line}");
        assert_eq!(processor.model().updated, (101..=head).collect::<Vec<_>>());
        let mut decisions = vec![101, 102];
        if expected != 0 {
            decisions.push(expected);
        }
        assert_eq!(processor.model().evaluated, decisions, "{line}");
    }
}

#[test]
fn sink_rechecks_clock_uncertainty_and_head_during_silence() {
    let budget = foundation_rs::AgeBudget {
        max_age_ns: 100,
        uncertainty_ns: 10,
    };
    let id = event(107).id;
    let fresh = |now| budget.current(id, Some(id), TimestampNs(100), TimestampNs(now));
    assert!(!fresh(109) && fresh(110) && fresh(190) && !fresh(191));
    assert!(!budget.current(id, Some(event(108).id), TimestampNs(100), TimestampNs(120)));
    assert!(!budget.current(id, None, TimestampNs(100), TimestampNs(120)));
    assert!(!budget.accepts(TimestampNs(i64::MIN), TimestampNs(i64::MAX)));
}
