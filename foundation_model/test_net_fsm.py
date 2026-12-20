"""Tests for foundation_model.net_fsm two-box FSM, NetTopicMux, and 200-seed DST."""

from .core import (
    EmissionMode,
    EventId,
    FetchRange,
    FetchReply,
    GapReason,
    Heartbeat,
    Policy,
    StreamEvent,
    StreamGap,
    StreamHealth,
    TopicKey,
    fresh_epoch,
)
from .net_fsm import (
    ChaosConfig,
    CloseSocket,
    ConnClosed,
    ConnectingState,
    ConnOpened,
    DisconnectedState,
    FetchReplyMsg,
    FetchRpcReq,
    NetConfig,
    NetServerNode,
    NetTopicMux,
    NodeStep,
    OpenSocket,
    OperatorReset,
    ProdNetNode,
    RxWire,
    SendWire,
    SubAck,
    SubscribeReq,
    Tick,
    WireEvent,
    WireHeartbeat,
    run_chaos_trial,
)

TOPIC_A = TopicKey("SZ", "SZSE", "000001", "TICK")
TOPIC_B = TopicKey("SH", "SSE", "600000", "TICK")


def _ev(topic: TopicKey, seq: int, ts_ns: int, payload: int, *, epoch: int = 1) -> StreamEvent[int]:
    return StreamEvent(EventId(epoch, topic, seq), ts_ns, payload)


def _assert_withdrawn(node: ProdNetNode[int], result: NodeStep[int]) -> None:
    assert result.health is node.health is StreamHealth.OFFLINE
    assert node.current_head is None
    assert result.emitted == ()


def test_zombie_conngen_and_blackhole_ttl_rescue() -> None:
    cfg = NetConfig(
        connect_timeout_ns=100,
        liveness_ttl_ns=500,
        fetch_timeout_ns=100,
        max_fetch_retries=2,
        backoff_base_ns=50,
        backoff_max_ns=200,
    )
    node: ProdNetNode[int] = ProdNetNode(TOPIC_A, Policy.ORDERED, cfg)

    s1 = node.step(Tick(0))
    assert s1.socket_cmds == (OpenSocket(1),)
    assert isinstance(node.transport.state, ConnectingState)

    s_open = node.step(ConnOpened(1, 10))
    assert s_open.socket_cmds == (SendWire(1, SubscribeReq(TOPIC_A)),)
    assert node.step(RxWire(1, SubAck(1, TOPIC_A, 0), 20)).health is StreamHealth.HEALTHY

    # Zombie ConnGen 99 is ignored.
    assert node.step(ConnClosed(99, 30)).socket_cmds == ()
    assert node.step(RxWire(99, WireEvent(_ev(TOPIC_A, 1, 30, 100)), 30)).emitted == ()
    assert node.health is StreamHealth.HEALTHY

    # Blackhole: no wire traffic until liveness_ttl_ns=500 expires at 520.
    s_ttl = node.step(Tick(520))
    assert s_ttl.socket_cmds == (CloseSocket(1),)
    _assert_withdrawn(node, s_ttl)
    assert isinstance(node.transport.state, DisconnectedState)
    assert node.telemetry.zombie_gen_dropped == 2
    assert node.telemetry.reconnects == 1


def test_fetch_retry_exhaustion_triggers_force_reconnect_and_ignores_stale_req_id() -> None:
    cfg = NetConfig(
        connect_timeout_ns=100,
        liveness_ttl_ns=5000,
        fetch_timeout_ns=100,
        max_fetch_retries=2,
        max_fetch_chunk=10,
        backoff_base_ns=50,
        backoff_max_ns=200,
    )
    node: ProdNetNode[int] = ProdNetNode(TOPIC_A, Policy.ORDERED, cfg)
    _ = node.step(Tick(0))
    _ = node.step(ConnOpened(1, 10))
    _ = node.step(RxWire(1, SubAck(1, TOPIC_A, 0), 20))
    _ = node.step(RxWire(1, WireEvent(_ev(TOPIC_A, 1, 30, 10)), 30))

    gap_step = node.step(RxWire(1, WireEvent(_ev(TOPIC_A, 4, 40, 40)), 40))
    assert len(gap_step.socket_cmds) == 1
    first_send = gap_step.socket_cmds[0]
    assert isinstance(first_send, SendWire)
    assert isinstance(first_send.req, FetchRpcReq)
    first_req_id = first_send.req.req_id
    assert node.health is StreamHealth.SYNCING

    # Retry 1 at t=140.
    r1 = node.step(Tick(140))
    assert len(r1.socket_cmds) == 1
    second_send = r1.socket_cmds[0]
    assert isinstance(second_send, SendWire)
    assert isinstance(second_send.req, FetchRpcReq)
    assert second_send.req.req_id != first_req_id

    # A reply for a range other than the in-flight chunk (2..3) is stale and ignored.
    stale_reply = FetchReplyMsg(
        first_req_id,
        FetchReply(FetchRange(1, TOPIC_A, 2, 2), (_ev(TOPIC_A, 2, 35, 20),)),
    )
    assert node.step(RxWire(1, stale_reply, 150)).emitted == ()
    assert node.health is StreamHealth.SYNCING

    # Timeouts back off (100, 200, 400): retry 2 at t=340, exhaustion at t=740 -> CloseSocket.
    r2 = node.step(Tick(340))
    assert len(r2.socket_cmds) == 1
    exhausted = node.step(Tick(740))
    assert exhausted.socket_cmds == (CloseSocket(1),)
    _assert_withdrawn(node, exhausted)
    tel = node.telemetry
    assert tel.gaps_detected == 1
    assert tel.fetch_chunks_sent == 3
    assert tel.fetch_retries == 2
    assert tel.stale_req_dropped == 1
    assert tel.reconnects == 1


def test_burst_flood_2000_events_bounded_pending_window() -> None:
    cfg = NetConfig(max_pending_window=64)
    node: ProdNetNode[int] = ProdNetNode(TOPIC_A, Policy.ORDERED, cfg)
    _ = node.step(Tick(0))
    _ = node.step(ConnOpened(1, 10))
    _ = node.step(RxWire(1, SubAck(1, TOPIC_A, 0), 20))
    _ = node.step(RxWire(1, WireEvent(_ev(TOPIC_A, 1, 30, 1)), 30))

    for seq in range(3, 2003):
        _ = node.step(RxWire(1, WireEvent(_ev(TOPIC_A, seq, seq * 10, seq)), 30 + seq))
        assert node.pending_len <= 64
    assert node.pending_len == 64
    assert node.telemetry.peak_pending_len == 64


def test_net_topic_mux_head_of_line_isolation_over_flapping_socket() -> None:
    cfg = NetConfig(
        connect_timeout_ns=100,
        liveness_ttl_ns=5000,
        fetch_timeout_ns=200,
        max_fetch_retries=2,
        backoff_base_ns=50,
        backoff_max_ns=200,
    )
    mux: NetTopicMux[int] = NetTopicMux(cfg)
    _ = mux.register(TOPIC_A, Policy.ORDERED)
    _ = mux.register(TOPIC_B, Policy.ORDERED)

    _ = mux.step(Tick(0))
    open_step = mux.step(ConnOpened(1, 10))
    assert len(open_step.socket_cmds) == 2

    _ = mux.step(RxWire(1, SubAck(1, TOPIC_A, 0), 20))
    _ = mux.step(RxWire(1, SubAck(1, TOPIC_B, 0), 20))
    _ = mux.step(RxWire(1, WireEvent(_ev(TOPIC_A, 1, 100, 1)), 25))
    _ = mux.step(RxWire(1, WireEvent(_ev(TOPIC_B, 1, 100, 10)), 25))

    # Topic A hits a gap -> SYNCING, while Topic B stays HEALTHY and emits live events.
    gap_step = mux.step(RxWire(1, WireEvent(_ev(TOPIC_A, 5, 500, 5)), 30))
    assert gap_step.health_by_topic[TOPIC_A] is StreamHealth.SYNCING
    assert gap_step.health_by_topic[TOPIC_B] is StreamHealth.HEALTHY

    b_live = mux.step(RxWire(1, WireEvent(_ev(TOPIC_B, 2, 200, 20)), 35))
    assert [env.event.id.seqnum for env in b_live.emitted] == [2]
    assert b_live.health_by_topic[TOPIC_B] is StreamHealth.HEALTHY

    # Topic A faults on evicted fetch reply -> FAULTED, Topic B still HEALTHY!
    fetch_cmd = gap_step.socket_cmds[0]
    assert isinstance(fetch_cmd, SendWire)
    assert isinstance(fetch_cmd.req, FetchRpcReq)
    evicted = FetchReplyMsg(fetch_cmd.req.req_id, FetchReply(fetch_cmd.req.range, ()))
    fault_step = mux.step(RxWire(1, evicted, 40))
    assert fault_step.health_by_topic[TOPIC_A] is StreamHealth.FAULTED
    assert fault_step.gaps == (StreamGap(1, TOPIC_A, 2, GapReason.EVICTED),)
    assert fault_step.health_by_topic[TOPIC_B] is StreamHealth.HEALTHY

    # Socket flaps: ConnClosed -> backoff -> OpenSocket(2) -> ConnOpened(2).
    _ = mux.step(ConnClosed(1, 50))
    assert mux.step(Tick(100)).socket_cmds == (OpenSocket(2),)
    reopen = mux.step(ConnOpened(2, 110))
    # Only Topic B re-subscribes; Topic A stays FAULTED until OperatorReset.
    assert reopen.socket_cmds == (SendWire(2, SubscribeReq(TOPIC_B, 2)),)
    assert reopen.health_by_topic[TOPIC_A] is StreamHealth.FAULTED

    reset_step = mux.step(OperatorReset(120, topic=TOPIC_A, cursor=0))
    assert reset_step.health_by_topic[TOPIC_A] is StreamHealth.SYNCING
    assert reset_step.socket_cmds == (SendWire(2, SubscribeReq(TOPIC_A)),)


def test_net_server_node_and_200_seed_chaos_dst() -> None:
    server: NetServerNode[int] = NetServerNode(epoch=1, page_size=16, max_pages=16)
    _ = server.register(TOPIC_A)
    ev = server.publish(TOPIC_A, 100, 42)
    assert ev.id.seqnum == 1

    chaos = ChaosConfig(
        drop_prob=0.10,
        dup_prob=0.06,
        reorder_prob=0.15,
        disconnect_prob=0.02,
        blackhole_prob=0.01,
        fetch_drop_prob=0.08,
    )
    for seed in range(1, 201):
        res = run_chaos_trial(seed, num_events=80, chaos=chaos)
        assert res.gap is None
        seqnums = [env.event.id.seqnum for env in res.delivered]
        assert seqnums
        assert seqnums == list(range(seqnums[0], seqnums[0] + len(seqnums)))
        if res.final_health is StreamHealth.HEALTHY:
            assert seqnums[-1] == 80


_FAST = NetConfig(
    connect_timeout_ns=100,
    liveness_ttl_ns=5000,
    fetch_timeout_ns=100,
    max_fetch_retries=3,
    max_fetch_chunk=10,
    backoff_base_ns=50,
    backoff_max_ns=200,
)


def _subscribed(cursor: EventId | None, **kw: bool) -> ProdNetNode[int]:
    node: ProdNetNode[int] = ProdNetNode(TOPIC_A, Policy.ORDERED, _FAST, cursor=cursor, **kw)
    _ = node.step(Tick(0))
    _ = node.step(ConnOpened(1, 10))
    return node


def _fetch(step: NodeStep[int]) -> FetchRpcReq:
    (cmd,) = step.socket_cmds
    assert isinstance(cmd, SendWire)
    assert isinstance(cmd.req, FetchRpcReq)
    return cmd.req


def _reply(req: FetchRpcReq, *, epoch: int = 1) -> FetchReplyMsg[int]:
    rng = req.range
    rows = tuple(_ev(TOPIC_A, s, s, s, epoch=epoch) for s in range(rng.start, rng.end + 1))
    return FetchReplyMsg(req.req_id, FetchReply(rng, rows))


def test_late_same_range_reply_after_retry_is_accepted() -> None:
    node = _subscribed(EventId(1, TOPIC_A, 0))
    _ = node.step(RxWire(1, SubAck(1, TOPIC_A, 0), 20))
    _ = node.step(RxWire(1, WireEvent(_ev(TOPIC_A, 1, 1, 1)), 30))
    first = _fetch(node.step(RxWire(1, WireEvent(_ev(TOPIC_A, 4, 4, 4)), 40)))
    retry = _fetch(node.step(Tick(140)))
    assert retry.range == first.range
    assert retry.req_id != first.req_id

    late = node.step(RxWire(1, _reply(first), 150))
    assert [env.event.id.seqnum for env in late.emitted] == [2, 3, 4]
    assert late.health is StreamHealth.HEALTHY
    assert node.step(RxWire(1, _reply(retry), 160)).emitted == ()
    assert node.telemetry.stale_req_dropped == 1


def test_timeout_doubles_per_consecutive_timeout_and_resets_after_success() -> None:
    node = _subscribed(EventId(1, TOPIC_A, 0))
    _ = node.step(RxWire(1, SubAck(1, TOPIC_A, 0), 20))
    _ = node.step(RxWire(1, WireEvent(_ev(TOPIC_A, 1, 1, 1)), 30))
    _ = node.step(RxWire(1, WireEvent(_ev(TOPIC_A, 4, 4, 4)), 40))
    assert node.step(Tick(139)).socket_cmds == ()
    _ = _fetch(node.step(Tick(140)))  # waited 100
    assert node.step(Tick(339)).socket_cmds == ()
    retry = _fetch(node.step(Tick(340)))  # waited 200
    assert node.step(RxWire(1, _reply(retry), 350)).health is StreamHealth.HEALTHY

    # Success resets the backoff: the next gap waits 100 again.
    _ = _fetch(node.step(RxWire(1, WireEvent(_ev(TOPIC_A, 7, 7, 7)), 400)))
    assert node.step(Tick(499)).socket_cmds == ()
    _ = _fetch(node.step(Tick(500)))

    # SubAck timeouts back off too, and the count survives the reconnect.
    cold = _subscribed(None)
    assert cold.step(Tick(110)).socket_cmds == (CloseSocket(1),)  # waited 100
    assert cold.step(Tick(160)).socket_cmds == (OpenSocket(2),)
    _ = cold.step(ConnOpened(2, 170))
    assert cold.step(Tick(369)).socket_cmds == ()
    assert cold.step(Tick(370)).socket_cmds == (CloseSocket(2),)  # waited 200


def test_time_regression_keeps_topic_healthy_and_counts() -> None:
    for policy in (Policy.ORDERED, Policy.LATEST_ONLY):
        node: ProdNetNode[int] = ProdNetNode(TOPIC_A, policy, _FAST, cursor=EventId(1, TOPIC_A, 0))
        _ = node.step(Tick(0))
        _ = node.step(ConnOpened(1, 10))
        _ = node.step(RxWire(1, SubAck(1, TOPIC_A, 0), 20))
        seqs: list[int] = []
        for seq, ts in enumerate((1000, 10, 500, 2000), start=1):
            step = node.step(RxWire(1, WireEvent(_ev(TOPIC_A, seq, ts, seq)), 30 + seq))
            seqs.extend(env.event.id.seqnum for env in step.emitted)
            assert step.gap is None
        assert seqs == [1, 2, 3, 4], policy
        assert node.health is StreamHealth.HEALTHY, policy
        assert node.telemetry.time_regressions == 2, policy  # 10 and 500 are both below 1000


def test_sub_ack_with_new_epoch_rolls_over_and_catches_up_from_seq_1() -> None:
    node = _subscribed(EventId(1, TOPIC_A, 0))
    _ = node.step(RxWire(1, SubAck(1, TOPIC_A, 0), 20))
    for seq in (1, 2, 3, 5):  # seq 5 stays pending behind the hole at 4
        _ = node.step(RxWire(1, WireEvent(_ev(TOPIC_A, seq, seq, seq)), 30))
    _ = node.step(ConnClosed(1, 40))
    _ = node.step(Tick(100))
    assert node.step(ConnOpened(2, 110)).socket_cmds == (SendWire(2, SubscribeReq(TOPIC_A, 3)),)

    roll = node.step(RxWire(2, SubAck(2, TOPIC_A, 4), 120))
    assert roll.gap == StreamGap(2, TOPIC_A, 1, GapReason.EPOCH_ROLLOVER)
    assert roll.health is StreamHealth.SYNCING
    assert node.last_seq == 0
    req = _fetch(roll)
    assert req.range == FetchRange(2, TOPIC_A, 1, 4)
    done = node.step(RxWire(2, _reply(req, epoch=2), 130))
    assert [env.event.id for env in done.emitted] == [EventId(2, TOPIC_A, s) for s in range(1, 5)]
    assert node.current_head == EventId(2, TOPIC_A, 4)


def test_live_event_with_new_epoch_triggers_resubscribe() -> None:
    node = _subscribed(EventId(1, TOPIC_A, 0))
    _ = node.step(RxWire(1, SubAck(1, TOPIC_A, 0), 20))
    _ = node.step(RxWire(1, WireEvent(_ev(TOPIC_A, 1, 1, 1)), 30))

    new = node.step(RxWire(1, WireEvent(_ev(TOPIC_A, 1, 2, 1, epoch=2)), 40))
    assert new.emitted == ()
    assert new.socket_cmds == (SendWire(1, SubscribeReq(TOPIC_A, 1)),)
    assert new.health is StreamHealth.SYNCING
    # While re-subscribing, new-epoch frames are simply dropped.
    hb = WireHeartbeat(Heartbeat(2, TOPIC_A, 2, 50))
    assert node.step(RxWire(1, hb, 50)).socket_cmds == ()
    assert node.telemetry.stale_req_dropped == 2

    roll = node.step(RxWire(1, SubAck(2, TOPIC_A, 2), 60))
    assert roll.gap == StreamGap(2, TOPIC_A, 1, GapReason.EPOCH_ROLLOVER)
    done = node.step(RxWire(1, _reply(_fetch(roll), epoch=2), 70))
    assert [env.event.id.seqnum for env in done.emitted] == [1, 2]
    assert node.current_head == EventId(2, TOPIC_A, 2)


def test_from_head_cold_subscribe_skips_history_and_does_not_reanchor() -> None:
    node = _subscribed(None, from_head=True)
    anchored = node.step(RxWire(1, SubAck(1, TOPIC_A, 50_000), 20))
    assert anchored.socket_cmds == ()
    assert anchored.health is StreamHealth.HEALTHY
    assert node.telemetry.fetch_chunks_sent == 0
    for seq in (50_001, 50_002):
        live = node.step(RxWire(1, WireEvent(_ev(TOPIC_A, seq, seq, seq)), 30))
        assert [(env.event.id.seqnum, env.mode) for env in live.emitted] == [
            (seq, EmissionMode.LIVE)
        ]

    # A reconnect resumes from the cursor instead of re-anchoring at the newer head.
    _ = node.step(ConnClosed(1, 40))
    _ = node.step(Tick(100))
    resub = node.step(ConnOpened(2, 110))
    assert resub.socket_cmds == (SendWire(2, SubscribeReq(TOPIC_A, 50_002)),)
    req = _fetch(node.step(RxWire(2, SubAck(1, TOPIC_A, 50_005), 120)))
    assert req.range == FetchRange(1, TOPIC_A, 50_003, 50_005)
    done = node.step(RxWire(2, _reply(req), 130))
    assert [env.event.id.seqnum for env in done.emitted] == [50_003, 50_004, 50_005]


def test_fresh_epoch_is_an_int() -> None:
    assert isinstance(fresh_epoch(), int)


def test_cursorless_subscribe_fetches_a_lost_first_frame() -> None:
    node = _subscribed(None)
    _ = node.step(RxWire(1, SubAck(1, TOPIC_A, 0), 20))
    step = node.step(RxWire(1, WireEvent(_ev(TOPIC_A, 2, 2, 2)), 30))  # seq 1 lost
    assert step.emitted == ()
    assert _fetch(step).range == FetchRange(1, TOPIC_A, 1, 1)


def test_older_epoch_faults_and_older_live_frames_are_ignored() -> None:
    node = _subscribed(EventId(2, TOPIC_A, 0))
    _ = node.step(RxWire(1, SubAck(2, TOPIC_A, 0), 20))
    _ = node.step(RxWire(1, WireEvent(_ev(TOPIC_A, 1, 1, 1, epoch=2)), 30))
    zombie = node.step(RxWire(1, WireEvent(_ev(TOPIC_A, 2, 2, 2, epoch=1)), 40))
    assert (zombie.socket_cmds, zombie.emitted, zombie.health) == ((), (), StreamHealth.HEALTHY)

    _ = node.step(ConnClosed(1, 50))
    _ = node.step(Tick(100))
    _ = node.step(ConnOpened(2, 110))
    stale = node.step(RxWire(2, SubAck(1, TOPIC_A, 9), 120))
    assert stale.health is StreamHealth.FAULTED
    assert stale.gap is not None
    assert stale.gap.reason is GapReason.EPOCH_MISMATCH
