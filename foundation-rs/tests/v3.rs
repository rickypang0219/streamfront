use foundation_rs::v3::{
    Bucket, Control, Delivery, DeltaBookCodec, Fanout, FetchError, Frame, Item, LinkBudget,
    RamGateway, Receiver, WatermarkBarrier, Window,
};
use foundation_rs::{
    AgeBudget, Envelope, Epoch, EventId, FetchRange, NetConfig, SeqNum, SignalModel, StreamEvent,
    StreamHealth, TimestampNs as Ns, TopicKey,
};

const T: TopicKey = TopicKey {
    origin: "SZ",
    exchange: "PA",
    symbol: "CU",
    kind: "depth",
};
const AGE: AgeBudget = AgeBudget {
    max_age_ns: 100,
    uncertainty_ns: 0,
};
const SECOND: i64 = 1_000_000_000;

const fn id(seq: u64) -> EventId {
    EventId {
        topic: T,
        epoch: Epoch(1),
        seqnum: SeqNum(seq),
    }
}
fn row(n: u64) -> Frame<u64> {
    at(id(n), i64::try_from(n).unwrap())
}
fn at(k: EventId, ts: i64) -> Frame<u64> {
    Frame::new(
        StreamEvent {
            id: k,
            ts_ns: Ns(ts),
            payload: k.seqnum.0,
        },
        k.seqnum,
        true,
    )
    .unwrap()
}
fn bucket() -> LinkBudget {
    LinkBudget {
        live: Bucket::new(375_000, 75_000),
        repair: Bucket::new(100_000, 64_000),
    }
}
fn gateway(rows: usize, max_gap: u64, max_chunk: usize) -> RamGateway<u64> {
    RamGateway::new(
        T,
        Epoch(1),
        Window {
            rows,
            max_gap,
            max_chunk,
            max_frame_bytes: 1000,
        },
    )
}
#[derive(Default, Debug, PartialEq, Eq)]
struct Model {
    warm: usize,
    updates: Vec<u64>,
    evaluated: Vec<u64>,
}
impl SignalModel<u64> for Model {
    type Signal = u64;
    fn update_state(&mut self, input: &Envelope<u64>) -> bool {
        self.updates.push(input.event.payload);
        self.updates.len() >= self.warm
    }
    fn evaluate_signal(&mut self, input: &Envelope<u64>) -> u64 {
        self.evaluated.push(input.event.id.seqnum.0);
        self.updates.iter().sum()
    }
}
type Leg = Receiver<u64, Model>;
fn leg(n: u64) -> Leg {
    Leg::new(id(n), Model::default(), AGE, NetConfig::default(), Ns(0))
}
fn reject(r: &mut Leg, now: i64) {
    assert!(!r.commit(Ns(now), |_, _| panic!("unexpected side effect")));
}
fn req(start: u64, end: u64) -> FetchRange {
    FetchRange {
        epoch: Epoch(1),
        topic: T,
        start: SeqNum(start),
        end: SeqNum(end),
    }
}

#[test]
fn v3_01_gate_at_sink() {
    let mut r = Leg::new(
        id(0),
        Model {
            warm: 2,
            ..Model::default()
        },
        AGE,
        NetConfig::default(),
        Ns(0),
    );
    let _ = r.receive(row(1), Ns(1));
    reject(&mut r, 1);
    let _ = r.receive(row(2), Ns(103));
    reject(&mut r, 103);
    let _ = r.receive(at(id(3), 104).forward(SeqNum(3), false), Ns(104));
    reject(&mut r, 104);
    assert_eq!(r.model().evaluated, []);
    let _ = r.receive(at(id(4), 105), Ns(105));
    reject(&mut r, 206);
    let _ = r.receive(at(id(5), 207), Ns(207));
    let _ = r.receive(at(id(7), 209), Ns(209));
    reject(&mut r, 209);
    let _ = r.receive(at(id(6), 208), Ns(210));
    assert!(r.commit(Ns(210), |k, v| assert_eq!((k, v), (id(7), 28))));
    reject(&mut r, 210);
    let _ = r.receive(at(id(8), 211), Ns(211));
    r.freeze();
    reject(&mut r, 211);
}

#[test]
fn v3_02_relay_invariance() {
    let cfg = NetConfig {
        max_fetch_chunk: 1,
        ..NetConfig::default()
    };
    let mut up = Leg::new(id(102), Model::default(), AGE, cfg, Ns(0));
    let mut window = gateway(8, 8, 1);
    for n in 103..=107 {
        assert!(window.append(row(n), 100));
        if n >= 105 {
            assert_eq!(up.receive(row(n), Ns(107)), []);
        }
    }
    assert_eq!(up.cursor(), id(102));
    assert_eq!(up.model().updates, []);
    let mut packets = up.repair(&window, &mut bucket(), Ns(108), 8);
    assert_eq!(packets.len(), 5);
    assert!(packets.iter().all(|f| f.head() == SeqNum(107)));
    assert!(up.commit(Ns(109), |k, v| assert_eq!((k, v), (id(107), 525))));
    assert_eq!(up.model().evaluated, [107]);
    for _ in 0..5 {
        let mut down = leg(102);
        let mut sent = vec![];
        let mut emitted = vec![];
        for f in packets {
            sent.extend(down.receive(f.clone(), Ns(110)));
            down.commit(Ns(110), |k, v| emitted.push((k, v)));
            assert_eq!(down.receive(f, Ns(110)), []);
        }
        assert_eq!(down.model(), up.model());
        assert_eq!(emitted, [(id(107), 525)]);
        packets = sent;
    }
    let mut later = leg(102);
    for f in packets {
        let _ = later.receive(f.forward(SeqNum(109), true), Ns(111));
    }
    assert_eq!(later.model().evaluated, []);
    let _ = later.receive(row(108).forward(SeqNum(109), true), Ns(112));
    let _ = later.receive(row(109), Ns(113));
    assert_eq!(later.model().evaluated, [109]);
}

#[test]
fn v3_03_epoch_replaces_every_processor() {
    let mut hub = Fanout::new(T, Epoch(1), true);
    let mut window = gateway(8, 8, 4);
    let mut legs = [leg(0), leg(0), leg(0)];
    for r in &mut legs {
        let _ = r.receive(row(1), Ns(1));
        assert_eq!(r.model().evaluated, [1]);
    }
    for i in 0..3 {
        hub.subscribe(i, Delivery::Complete, 4).unwrap();
    }
    assert!(hub.publish(&row(1)));
    assert!(window.append(row(1), 100));
    assert!(window.reset(Epoch(2)));
    assert!(hub.reset(Epoch(2)));
    assert!(!hub.reset(Epoch(2)));
    assert!(!hub.publish(&row(2)));
    assert_eq!(
        window.fetch(req(1, 1), &mut bucket(), Ns(10)),
        Err(FetchError::Reject)
    );
    let k = EventId {
        epoch: Epoch(2),
        ..id(1)
    };
    assert!(hub.publish(&at(k, 2)));
    for (i, r) in (0..).zip(&mut legs) {
        let Some(Item::Control(n)) = hub.poll(i) else {
            panic!("reset first")
        };
        assert_eq!(n.reason, Control::Reset);
        assert!(r.reset_epoch(n.head.epoch, Model::default()));
        assert!(!r.reset_epoch(n.head.epoch, Model::default()));
        reject(r, 2);
        let Some(Item::Data(f)) = hub.poll(i) else {
            panic!("data next")
        };
        let _ = r.receive(f, Ns(3));
        assert_eq!(r.model().updates, [1]);
        assert!(r.commit(Ns(3), |event, _| assert_eq!(event, k)));
    }
}

#[test]
fn v3_04_checkpoint_monotone() {
    let mut r = Leg::new(
        id(102),
        Model::default(),
        AGE,
        NetConfig::default(),
        Ns(102),
    );
    let _ = r.receive(row(107), Ns(107));
    assert_eq!(r.health(), StreamHealth::Syncing);
    assert!(!r.restore(id(103), Model::default(), Ns(103)));
    assert!(!r.restore(id(107), Model::default(), Ns(101)));
    assert!(!r.restore(
        EventId {
            epoch: Epoch(2),
            ..id(107)
        },
        Model::default(),
        Ns(107)
    ));
    assert!(r.restore(id(107), Model::default(), Ns(107)));
    assert!(!r.restore(id(107), Model::default(), Ns(107)));
    assert!(!r.restore(id(103), Model::default(), Ns(103)));
    reject(&mut r, 107);
    let _ = r.receive(at(id(108), 106), Ns(108));
    assert_eq!(r.health(), StreamHealth::Faulted);
    assert_eq!(r.model().evaluated, []);
}

#[test]
fn v3_05_twenty_second_outage() {
    let mut r = Leg::new(
        id(1),
        Model::default(),
        AgeBudget {
            max_age_ns: 3_000_000_000,
            uncertainty_ns: 0,
        },
        NetConfig {
            max_pending_events: 256,
            ..NetConfig::default()
        },
        Ns(0),
    );
    let mut wan = gateway(256, 200, 64);
    let mut limited = gateway(256, 20, 64);
    let mut link = bucket();
    for i in 2..=202 {
        assert!(wan.append(at(id(i), i64::try_from(i).unwrap() * SECOND / 10), 1000));
        assert!(limited.append(row(i), 1000));
    }
    let now = Ns(202 * SECOND / 10);
    let _ = r.receive(wan.live(&mut link, now, true).unwrap(), now);
    assert_eq!(r.missing(), Some(req(2, 65)));
    assert_eq!(r.repair(&wan, &mut link, now, 8).len(), 64);
    assert_eq!(r.missing(), Some(req(66, 129)));
    assert_eq!(r.repair(&wan, &mut link, now, 8), []);
    let mut emitted = vec![];
    for i in 203..223 {
        let t = Ns(i64::try_from(i).unwrap() * SECOND / 10);
        assert!(wan.append(at(id(i), t.0), 1000));
        let _ = r.receive(wan.live(&mut link, t, true).unwrap(), t);
        let _ = r.repair(&wan, &mut link, t, 8);
        if r.commit(t, |k, _| emitted.push(k)) {
            break;
        }
    }
    assert_eq!(r.health(), StreamHealth::Healthy);
    assert_eq!(r.cursor(), id(217));
    assert_eq!(emitted, [id(217)]);
    assert_eq!(r.model().updates, (2..=217).collect::<Vec<_>>());
    assert_eq!(link.repair.charged(), 200_000);
    assert_eq!(link.live.charged(), 16_000);
    let mut lost = leg(1);
    let _ = lost.receive(row(202), Ns(202));
    assert_eq!(lost.repair(&limited, &mut bucket(), Ns(202), 8), []);
    assert_eq!(lost.health(), StreamHealth::Faulted);
    assert!(lost.restore(
        id(202),
        Model {
            updates: (2..=202).collect(),
            ..Model::default()
        },
        Ns(202)
    ));
    assert_eq!(lost.health(), StreamHealth::Syncing);
}

fn capture(remote: bool) -> Vec<EventId> {
    let mut source = foundation_rs::ServerNode::new(Epoch(1), T, 4, 1);
    let mut recorder = Fanout::new(T, Epoch(1), true);
    recorder.subscribe(0, Delivery::Complete, 16).unwrap();
    let mut wan = gateway(4, 4, 4);
    let mut sgp = Fanout::new(T, Epoch(1), true);
    let mut budget = bucket();
    let mut stored = vec![];
    let mut blocked = 0;
    for i in 1..=10_000 {
        let now = Ns(i64::try_from(i).unwrap());
        let e = source.publish(now, i);
        let f = Frame::new(e, SeqNum(i), true).unwrap();
        assert!(recorder.publish(&f));
        assert!(wan.append(f, 1000));
        assert!(wan.live(&mut budget, now, sgp.wanted()).is_none());
        if remote {
            let user = i % 1000;
            sgp.subscribe(user, Delivery::LatestSnapshot, 1).unwrap();
            if wan.fetch(req(i, i), &mut budget, now) == Err(FetchError::Defer) {
                blocked += 1;
            }
            if let Some(frame) = wan.live(&mut budget, now, sgp.wanted()) {
                assert!(sgp.publish(&frame));
                assert_eq!(sgp.poll(user), Some(Item::Data(frame)));
            }
            assert!(sgp.unsubscribe(user));
        }
        if i % 10 == 0 {
            for _ in 0..10 {
                let Some(Item::Data(data)) = recorder.poll(0) else {
                    panic!("lost a local row")
                };
                stored.push(data.event().id);
            }
        }
    }
    if remote {
        assert_eq!(blocked, 9936);
        assert_eq!(budget.live.charged(), 75_000);
        assert_eq!(budget.repair.charged(), 64_000);
    } else {
        assert_eq!(budget.live.charged() + budget.repair.charged(), 0);
    }
    stored
}

#[test]
fn v3_06_reconnect_storm_does_not_change_capture() {
    let baseline = capture(false);
    assert_eq!(baseline, (1..=10_000).map(id).collect::<Vec<_>>());
    assert_eq!(capture(true), baseline);
}

struct Probe(std::rc::Rc<std::cell::Cell<usize>>);
impl foundation_rs::WarmStore<u64> for Probe {
    fn read_range(&self, _: FetchRange) -> Vec<StreamEvent<u64>> {
        self.0.set(self.0.get() + 1);
        vec![]
    }
    fn coverage(&self, _: Epoch, _: TopicKey) -> foundation_rs::IntervalSet {
        self.0.set(self.0.get() + 1);
        foundation_rs::IntervalSet::new()
    }
    fn reclaim_verified(&mut self, _: foundation_rs::SyncAck) -> u64 {
        panic!("unexpected reclamation")
    }
}

#[test]
fn v3_07_expired_ranges_never_touch_storage() {
    let calls = std::rc::Rc::new(std::cell::Cell::new(0));
    let mut source = foundation_rs::ServerNode::new(Epoch(1), T, 4, 1)
        .with_warm_store(Box::new(Probe(calls.clone())));
    let mut wan = gateway(4, 16, 4);
    let mut link = bucket();
    for i in 1..=8 {
        let event = source.publish(Ns(1), i);
        assert!(wan.append(Frame::new(event, SeqNum(i), true).unwrap(), 100));
    }
    for _ in 0..100 {
        assert_eq!(
            wan.fetch(req(1, 4), &mut link, Ns(1)),
            Err(FetchError::Checkpoint)
        );
        assert_eq!(wan.fetch(req(5, 8), &mut link, Ns(1)).unwrap().len(), 4);
    }
    assert_eq!(link.repair.charged(), 40_000);
    assert_eq!(
        wan.fetch(req(1, u64::MAX), &mut link, Ns(2)),
        Err(FetchError::Reject)
    );
    assert_eq!(calls.get(), 0);
    let _ = source.fetch(req(1, 4));
    assert!(calls.get() > 0);
}

#[test]
fn v3_08_multi_leg_completeness_and_skew() {
    let [a, b, c] = [
        T,
        TopicKey { symbol: "LME", ..T },
        TopicKey { symbol: "FX", ..T },
    ]
    .map(|topic| EventId { topic, ..id(1) });
    let anchors = [a, b, c].map(|k| EventId {
        seqnum: SeqNum(0),
        ..k
    });
    let barrier = || {
        WatermarkBarrier::new(
            &anchors,
            AgeBudget {
                max_age_ns: 500,
                uncertainty_ns: 1,
            },
            20,
        )
    };
    let mut w = barrier();
    for k in [b, c] {
        assert!(w.push(at(k, 400)));
        assert!(w.mark(k, Ns(400)));
    }
    assert!(w.take(Ns(405)).is_none());
    assert!(w.push(at(a, 100)));
    assert!(w.mark(a, Ns(400)));
    assert!(w.take(Ns(405)).is_none());
    assert!(!w.push(at(id(2), 400)));
    let mut w = barrier();
    for k in [c, b, a] {
        assert!(w.push(at(k, if k == a { 395 } else { 400 })));
    }
    assert!(w.take(Ns(410)).is_none());
    for k in [a, c, b] {
        assert!(w.mark(k, Ns(400)));
    }
    assert!(w.take(Ns(901)).is_none());
    assert_eq!(w.take(Ns(410)).unwrap().len(), 3);
    assert!(w.take(Ns(410)).is_none());
    w.withdraw(a.topic);
    assert!(w.take(Ns(415)).is_none());
}

#[test]
fn v3_09_delta_gap_cannot_corrupt_book() {
    let mut enc = DeltaBookCodec::new(T, Epoch(1), 42);
    let mut dec = DeltaBookCodec::new(T, Epoch(1), 42);
    let mut data = vec![];
    for (n, bid) in (1..).zip([100, 105, 106, 107]) {
        let ev = StreamEvent {
            id: id(n),
            ts_ns: Ns(i64::try_from(n).unwrap()),
            payload: vec![bid, 10, bid + 1, 20],
        };
        let f = Frame::new(ev, SeqNum(n), true).unwrap();
        data.push(enc.encode(&f, n == 4).unwrap());
    }
    assert_eq!(
        data[0],
        [
            0x53, 0x46, 0x33, 1, 42, 1, 1, 0, 1, 1, 4, 0xc8, 1, 20, 0xca, 1, 40
        ]
    );
    assert!(dec.decode(&data[0]).is_some());
    assert!(dec.decode(&data[2]).is_none());
    assert!(dec.decode(&data[1][..data[1].len() - 1]).is_none());
    let mut invalid = data[1].clone();
    invalid.push(120);
    assert!(dec.decode(&invalid).is_none());
    assert!(
        DeltaBookCodec::new(T, Epoch(2), 42)
            .decode(&data[0])
            .is_none()
    );
    assert!(
        DeltaBookCodec::new(T, Epoch(1), 41)
            .decode(&data[0])
            .is_none()
    );
    assert_eq!(dec.decode(&data[3]).unwrap().event().payload[0], 107);
    assert!(dec.decode(&data[0]).is_none());
}

#[test]
fn v3_10_policy_registration_order_and_overflow() {
    for order in [[1, 2], [2, 1]] {
        let mut h = Fanout::new(T, Epoch(1), true);
        for i in order {
            h.subscribe(
                i,
                if i == 1 {
                    Delivery::Complete
                } else {
                    Delivery::LatestSnapshot
                },
                2,
            )
            .unwrap();
        }
        h.subscribe(2, Delivery::LatestSnapshot, 2).unwrap();
        assert!(h.subscribe(2, Delivery::Complete, 2).is_err());
        for n in [105, 107, 103] {
            assert!(h.publish(&row(n)));
        }
        assert_eq!(h.poll(2), Some(Item::Data(row(107))));
        let Some(Item::Control(n)) = h.poll(1) else {
            panic!("missing overflow")
        };
        assert_eq!(n.reason, Control::Lagged);
        assert_eq!(n.head, id(107));
        assert!(!h.unsubscribe(2) && h.wanted());
        assert!(h.unsubscribe(1) && !h.wanted());
    }
    assert!(
        Fanout::<u64>::new(T, Epoch(1), false)
            .subscribe(3, Delivery::LatestSnapshot, 1)
            .is_err()
    );
}
#[test]
fn lean_composition_vectors() {
    let cases = include_str!("../../proofs/composition.csv");
    assert_eq!(cases.lines().count(), 900);
    for line in cases.lines() {
        let [n, head, relay, valid, fresh, expected]: [u64; 6] = line
            .split(',')
            .map(|x| x.parse().unwrap())
            .collect::<Vec<_>>()
            .try_into()
            .unwrap();
        let mut r = leg(n - 1);
        let now = Ns(i64::try_from(n + if fresh == 1 { 0 } else { 101 }).unwrap());
        let _ = r.receive(
            row(n)
                .forward(SeqNum(head), true)
                .forward(SeqNum(relay), valid == 1),
            now,
        );
        let mut trace = vec![];
        r.commit(now, |k, _| trace.push(k.seqnum.0));
        assert_eq!(r.model().updates, [n]);
        assert_eq!(trace, r.model().evaluated, "{line}");
        assert_eq!(
            trace,
            if expected == 0 {
                vec![]
            } else {
                vec![expected]
            },
            "{line}"
        );
    }
}

#[test]
fn queued_progress_and_overflow_repair() {
    let mut hub = Fanout::with_limits(T, Epoch(1), true, 2, 5);
    assert!(hub.subscribe(1, Delivery::Complete, 6).is_err());
    hub.subscribe(1, Delivery::Complete, 5).unwrap();
    hub.subscribe(2, Delivery::Complete, 2).unwrap();
    assert!(hub.subscribe(3, Delivery::Complete, 1).is_err());
    for n in 103..=107 {
        assert!(hub.publish(&row(n)));
    }
    let mut r = leg(102);
    let mut intents = vec![];
    for _ in 0..5 {
        let Some(Item::Data(f)) = hub.poll(1) else {
            panic!("row")
        };
        assert_eq!(f.head(), SeqNum(107));
        let _ = r.receive(f, Ns(110));
        r.commit(Ns(110), |k, _| intents.push(k));
    }
    assert_eq!(intents, [id(107)]);
    let Some(Item::Control(n)) = hub.poll(2) else {
        panic!("overflow")
    };
    assert_eq!(n.reason, Control::Lagged);
    let mut lag = leg(102);
    let _ = lag.announce(n.head, Ns(110));
    let Some(Item::Data(f)) = hub.poll(2) else {
        panic!("new head")
    };
    let _ = lag.receive(f, Ns(110));
    let pending = lag.pending_request().unwrap();
    let _ = lag.resolve(pending, Ok((103..=107).map(row).collect()), Ns(111));
    assert!(lag.commit(Ns(111), |k, _| assert_eq!(k, id(107))));
    assert_eq!(lag.model(), r.model());
}

#[test]
fn reset_survives_another_control() {
    let mut hub = Fanout::new(T, Epoch(1), true);
    hub.subscribe(1, Delivery::Complete, 1).unwrap();
    hub.subscribe(2, Delivery::LatestSnapshot, 1).unwrap();
    assert!(hub.reset(Epoch(2)));
    let key = |i| EventId {
        epoch: Epoch(2),
        ..id(i)
    };
    for i in 1..=2 {
        assert!(hub.publish(&at(key(i), 2)));
    }
    for client in [1, 2] {
        let Some(Item::Control(n)) = hub.poll(client) else {
            panic!("reset")
        };
        assert_eq!(n.reason, Control::Reset);
        assert_eq!(n.head, key(0));
    }
    let Some(Item::Control(n)) = hub.poll(1) else {
        panic!("lag")
    };
    assert_eq!(n.reason, Control::Lagged);
    assert!(hub.publish(&at(key(2), 2).forward(SeqNum(2), false)));
    let Some(Item::Control(n)) = hub.poll(2) else {
        panic!("withdraw")
    };
    assert_eq!(n.reason, Control::Withdraw);
    assert!(hub.poll(2).is_none());
}

#[test]
fn reconnect_requests_and_duplicate_reply() {
    let mut r = Leg::new(
        id(0),
        Model::default(),
        AGE,
        NetConfig {
            max_fetch_chunk: 2,
            ..NetConfig::default()
        },
        Ns(0),
    );
    let _ = r.receive(row(1), Ns(1));
    r.suspend();
    reject(&mut r, 1);
    assert_eq!(r.receive(row(5), Ns(5)), []);
    assert!(!r.resume(id(0), Ns(6)));
    assert!(r.resume(id(5), Ns(6)));
    let p = r.pending_request().unwrap();
    let _ = r.receive(row(6), Ns(6));
    assert_eq!(r.resolve(p, Err(FetchError::Defer), Ns(6)), []);
    let wrong = (foundation_rs::ReqId(p.0.0 + 1), p.1);
    assert_eq!(r.resolve(wrong, Err(FetchError::Checkpoint), Ns(6)), []);
    assert_eq!(r.pending_request(), Some(p));
    assert_eq!(r.resolve(p, Ok(vec![row(2), row(3)]), Ns(7)).len(), 2);
    assert_eq!(r.resolve(p, Err(FetchError::Reject), Ns(8)), []);
    let current = r.pending_request().unwrap();
    assert_ne!(current, p);
    assert_eq!(r.resolve(current, Ok(vec![row(4), row(5)]), Ns(9)).len(), 3);
    assert!(r.commit(Ns(9), |k, _| assert_eq!(k, id(6))));
    assert_eq!(r.model().updates, [1, 2, 3, 4, 5, 6]);
}

#[test]
fn repair_validation_is_atomic() {
    for bad in [
        vec![at(id(1), 0), row(2)],
        vec![
            row(1),
            at(
                EventId {
                    epoch: Epoch(2),
                    ..id(2)
                },
                2,
            ),
        ],
        vec![row(1)],
        vec![row(2), row(1)],
        vec![row(1), row(1)],
    ] {
        let mut r = leg(0);
        let _ = r.receive(row(3), Ns(3));
        let request = r.pending_request().unwrap();
        let _ = r.receive(row(1), Ns(3));
        assert_eq!(r.resolve(request, Ok(bad), Ns(4)), []);
        assert_eq!(r.health(), StreamHealth::Faulted);
        assert_eq!(r.model().updates, []);
        assert_eq!(r.cursor(), id(0));
    }
}

#[test]
fn future_epoch_fences_old_checkpoints_and_progress() {
    let mut r = leg(0);
    let _ = r.receive(row(1), Ns(1));
    let key = |i| EventId {
        epoch: Epoch(3),
        ..id(i)
    };
    let _ = r.announce(key(4), Ns(2));
    assert_eq!(r.health(), StreamHealth::Faulted);
    assert!(!r.restore(id(2), Model::default(), Ns(2)));
    assert!(!r.reset_epoch(Epoch(2), Model::default()));
    assert!(r.reset_epoch(Epoch(3), Model::default()));
    assert_eq!(r.head(), SeqNum(4));
    for i in 1..=4 {
        let _ = r.receive(at(key(i), i64::try_from(i).unwrap()), Ns(5));
    }
    assert_eq!(r.model().evaluated, [4]);
    let _ = r.receive(at(key(4), 3), Ns(6));
    reject(&mut r, 6);
    assert_eq!(r.health(), StreamHealth::Faulted);
}

#[test]
fn post_fold_clock_and_checkpoint_time() {
    let mut r = leg(0).with_clock(|| Ns(102));
    let _ = r.receive(row(1), Ns(1));
    assert_eq!(r.model().updates, [1]);
    assert_eq!(r.model().evaluated, []);
    let _ = r.receive(at(id(5), 500), Ns(500));
    assert!(!r.restore(id(5), Model::default(), Ns(499)));
}

#[test]
fn all_repair_arrival_orders_keep_folds() {
    fn visit(order: &mut [u64; 5], i: usize) -> usize {
        if i < order.len() {
            let mut count = 0;
            for j in i..order.len() {
                order.swap(i, j);
                count += visit(order, i + 1);
                order.swap(i, j);
            }
            return count;
        }
        let mut r = Leg::new(
            id(102),
            Model::default(),
            AGE,
            NetConfig {
                max_fetch_chunk: 2,
                ..NetConfig::default()
            },
            Ns(0),
        );
        let mut trace = vec![];
        for &n in order.iter() {
            let f = row(n).forward(SeqNum(107), true);
            let _ = r.receive(f.clone(), Ns(110));
            r.commit(Ns(110), |k, _| trace.push(k));
            assert_eq!(r.receive(f, Ns(111)), []);
        }
        assert_eq!(r.model().updates, [103, 104, 105, 106, 107]);
        assert_eq!(r.model().evaluated, [107]);
        assert_eq!(trace, [id(107)]);
        1
    }
    assert_eq!(visit(&mut [103, 104, 105, 106, 107], 0), 120);
}

#[test]
fn lean_composition_traces() {
    let cases = include_str!("../../proofs/traces.csv");
    assert_eq!(cases.lines().count(), 270);
    for line in cases.lines() {
        let [h, relay, veto, stale, known, mask, total]: [u64; 7] = line
            .split(',')
            .map(|x| x.parse().unwrap())
            .collect::<Vec<_>>()
            .try_into()
            .unwrap();
        let mut r = leg(102);
        let mut trace = vec![];
        for n in 103..=107 {
            let ts = i64::try_from(n * 1000).unwrap();
            let now = Ns(ts + if n == stale { 101 } else { 0 });
            let f = at(id(n), ts).forward(SeqNum(if n == 103 { h } else { n }), true);
            let _ = r.receive(
                f.forward(SeqNum(if n == 103 { relay } else { n }), n != veto),
                now,
            );
            r.commit(now, |k, _| trace.push(k.seqnum.0));
        }
        let expected: Vec<u64> = (103..=107)
            .filter(|n| mask & (1 << (n - 103)) != 0)
            .collect();
        assert_eq!(r.cursor(), id(107));
        assert_eq!(r.head(), SeqNum(known));
        assert_eq!(r.model().updates.iter().sum::<u64>(), total);
        assert_eq!(trace, r.model().evaluated, "{line}");
        assert_eq!(trace, expected, "{line}");
    }
}

#[test]
fn future_watermark_cannot_authorize_an_older_vector() {
    let b = TopicKey { symbol: "B", ..T };
    let mut w = WatermarkBarrier::new(&[id(0), EventId { topic: b, ..id(0) }], AGE, 20);
    for topic in [T, b] {
        let k = EventId { topic, ..id(1) };
        assert!(w.push(at(k, 100)));
        assert!(w.mark(k, Ns(100)));
    }
    assert!(!w.mark(id(2), Ns(101)));
    assert!(w.take(Ns(105)).is_none());
    let k = |i| EventId {
        epoch: Epoch(2),
        ..id(i)
    };
    assert!(!w.push(at(k(4), 100)));
    assert!(w.push(at(k(1), 100)));
    assert!(!w.mark(k(1), Ns(100)));
    assert!(w.take(Ns(105)).is_none());
    for i in 2..=4 {
        assert!(w.push(at(k(i), 100)));
    }
    assert!(w.mark(k(4), Ns(100)));
    assert!(w.take(Ns(105)).is_some());
}
