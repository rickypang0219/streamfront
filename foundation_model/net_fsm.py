"""Sans-I/O two-box network FSM, topic multiplexer, and communication DST harness."""

from bisect import bisect_left
from collections import deque
from dataclasses import dataclass, field, replace

from .core import (
    EmissionMode,
    Envelope,
    EventId,
    FetchRange,
    FetchReply,
    GapReason,
    Heartbeat,
    Policy,
    ServerNode,
    StreamEvent,
    StreamGap,
    StreamHealth,
    TopicKey,
    TopicMismatchError,
    WarmStore,
)

type ConnGen = int
type ReqId = int


class InvalidNetConfigError(ValueError):
    def __init__(self, field_name: str, value: int) -> None:
        super().__init__(f"{field_name} must be positive, got {value}")


class UnregisteredTopicError(KeyError):
    def __init__(self, topic: TopicKey) -> None:
        super().__init__(f"unregistered topic {topic}")


@dataclass(frozen=True, slots=True)
class SyncTelemetry:
    frames_ingested: int = 0
    frames_emitted_live: int = 0
    frames_emitted_replay: int = 0
    duplicates_dropped: int = 0
    zombie_gen_dropped: int = 0
    stale_req_dropped: int = 0
    gaps_detected: int = 0
    fetch_chunks_sent: int = 0
    fetch_retries: int = 0
    reconnects: int = 0
    peak_pending_len: int = 0
    time_regressions: int = 0


@dataclass(slots=True)
class _SyncCounters:
    frames_ingested: int = 0
    frames_emitted_live: int = 0
    frames_emitted_replay: int = 0
    duplicates_dropped: int = 0
    stale_req_dropped: int = 0
    gaps_detected: int = 0
    fetch_chunks_sent: int = 0
    fetch_retries: int = 0
    peak_pending_len: int = 0
    time_regressions: int = 0

    def snapshot(self) -> SyncTelemetry:
        return SyncTelemetry(
            frames_ingested=self.frames_ingested,
            frames_emitted_live=self.frames_emitted_live,
            frames_emitted_replay=self.frames_emitted_replay,
            duplicates_dropped=self.duplicates_dropped,
            stale_req_dropped=self.stale_req_dropped,
            gaps_detected=self.gaps_detected,
            fetch_chunks_sent=self.fetch_chunks_sent,
            fetch_retries=self.fetch_retries,
            peak_pending_len=self.peak_pending_len,
            time_regressions=self.time_regressions,
        )


@dataclass(frozen=True, slots=True)
class NetConfig:
    connect_timeout_ns: int = 2_000_000_000
    liveness_ttl_ns: int = 5_000_000_000
    fetch_timeout_ns: int = 1_000_000_000
    max_fetch_retries: int = 3
    max_fetch_chunk: int = 256
    max_pending_window: int = 4096
    backoff_base_ns: int = 100_000_000
    backoff_max_ns: int = 5_000_000_000

    def __post_init__(self) -> None:
        checks = (
            ("connect_timeout_ns", self.connect_timeout_ns),
            ("liveness_ttl_ns", self.liveness_ttl_ns),
            ("fetch_timeout_ns", self.fetch_timeout_ns),
            ("max_fetch_retries", self.max_fetch_retries),
            ("max_fetch_chunk", self.max_fetch_chunk),
            ("max_pending_window", self.max_pending_window),
            ("backoff_base_ns", self.backoff_base_ns),
            ("backoff_max_ns", self.backoff_max_ns),
        )
        for name, val in checks:
            if val <= 0:
                raise InvalidNetConfigError(name, val)


@dataclass(frozen=True, slots=True)
class SubscribeReq:
    topic: TopicKey
    cursor: int | None = None


@dataclass(frozen=True, slots=True)
class FetchRpcReq:
    req_id: ReqId
    range: FetchRange


type WireReq = SubscribeReq | FetchRpcReq


@dataclass(frozen=True, slots=True)
class SubAck:
    epoch: int
    topic: TopicKey
    latest_seqnum: int


@dataclass(frozen=True, slots=True)
class WireEvent[P]:
    event: StreamEvent[P]


@dataclass(frozen=True, slots=True)
class WireHeartbeat:
    hb: Heartbeat


@dataclass(frozen=True, slots=True)
class FetchReplyMsg[P]:
    req_id: ReqId
    reply: FetchReply[P]


type WireMsg[P] = SubAck | WireEvent[P] | WireHeartbeat | FetchReplyMsg[P]


@dataclass(frozen=True, slots=True)
class OpenSocket:
    conn_gen: ConnGen


@dataclass(frozen=True, slots=True)
class CloseSocket:
    conn_gen: ConnGen


@dataclass(frozen=True, slots=True)
class SendWire:
    conn_gen: ConnGen
    req: WireReq


type SocketCmd = OpenSocket | CloseSocket | SendWire


@dataclass(frozen=True, slots=True)
class DisconnectedState:
    next_retry_at_ns: int
    backoff_attempt: int


@dataclass(frozen=True, slots=True)
class ConnectingState:
    conn_gen: ConnGen
    deadline_ns: int
    backoff_attempt: int


@dataclass(frozen=True, slots=True)
class ConnectedState:
    conn_gen: ConnGen
    last_rx_ns: int


type TransportState = DisconnectedState | ConnectingState | ConnectedState


class TransportSessionFsm[P]:
    """Box 1: Transport connection lifecycle with ConnGen isolation and clamped backoff."""

    def __init__(self, config: NetConfig) -> None:
        self._config = config
        self._state: TransportState = DisconnectedState(next_retry_at_ns=0, backoff_attempt=0)
        self._next_gen: ConnGen = 1
        self._zombie_gen_dropped = 0
        self._reconnects = 0

    @property
    def zombie_gen_dropped(self) -> int:
        return self._zombie_gen_dropped

    @property
    def reconnects(self) -> int:
        return self._reconnects

    @property
    def state(self) -> TransportState:
        return self._state

    @property
    def is_connected(self) -> bool:
        return isinstance(self._state, ConnectedState)

    @property
    def conn_gen(self) -> ConnGen | None:
        match self._state:
            case ConnectingState(conn_gen=gen) | ConnectedState(conn_gen=gen):
                return gen
            case DisconnectedState():
                return None

    def _backoff_ns(self, attempt: int) -> int:
        shift = min(attempt, 30)
        return min(self._config.backoff_max_ns, self._config.backoff_base_ns * (1 << shift))

    def on_tick(self, now_ns: int) -> tuple[SocketCmd, ...]:
        match self._state:
            case DisconnectedState(next_retry_at_ns=retry_at, backoff_attempt=attempt):
                if now_ns < retry_at:
                    return ()
                gen = self._next_gen
                self._next_gen += 1
                self._state = ConnectingState(
                    conn_gen=gen,
                    deadline_ns=now_ns + self._config.connect_timeout_ns,
                    backoff_attempt=attempt,
                )
                return (OpenSocket(gen),)
            case ConnectingState(conn_gen=gen, deadline_ns=deadline, backoff_attempt=attempt):
                if now_ns < deadline:
                    return ()
                return self._close_and_backoff(gen, now_ns, attempt)
            case ConnectedState(conn_gen=gen, last_rx_ns=last_rx):
                if now_ns - last_rx < self._config.liveness_ttl_ns:
                    return ()
                return self._close_and_backoff(gen, now_ns, 0)

    def _close_and_backoff(self, gen: ConnGen, now_ns: int, attempt: int) -> tuple[SocketCmd, ...]:
        self._reconnects += 1
        delay = self._backoff_ns(attempt)
        self._state = DisconnectedState(
            next_retry_at_ns=now_ns + delay,
            backoff_attempt=attempt + 1,
        )
        return (CloseSocket(gen),)

    def on_conn_opened(self, conn_gen: ConnGen, now_ns: int) -> tuple[SocketCmd, ...]:
        match self._state:
            case ConnectingState(conn_gen=active_gen) if conn_gen == active_gen:
                self._state = ConnectedState(conn_gen=conn_gen, last_rx_ns=now_ns)
                return ()
            case _:
                self._zombie_gen_dropped += 1
                return ()

    def on_conn_closed(self, conn_gen: ConnGen, now_ns: int) -> tuple[SocketCmd, ...]:
        match self._state:
            case ConnectingState(conn_gen=active_gen, backoff_attempt=attempt) if (
                conn_gen == active_gen
            ):
                self._reconnects += 1
                delay = self._backoff_ns(attempt)
                self._state = DisconnectedState(
                    next_retry_at_ns=now_ns + delay,
                    backoff_attempt=attempt + 1,
                )
                return ()
            case ConnectedState(conn_gen=active_gen) if conn_gen == active_gen:
                self._reconnects += 1
                delay = self._backoff_ns(0)
                self._state = DisconnectedState(
                    next_retry_at_ns=now_ns + delay,
                    backoff_attempt=1,
                )
                return ()
            case _:
                self._zombie_gen_dropped += 1
                return ()

    def on_rx_wire(self, conn_gen: ConnGen, now_ns: int) -> bool:
        match self._state:
            case ConnectedState(conn_gen=active_gen) if conn_gen == active_gen:
                self._state = ConnectedState(conn_gen=conn_gen, last_rx_ns=now_ns)
                return True
            case _:
                self._zombie_gen_dropped += 1
                return False

    def force_reconnect(self, now_ns: int) -> tuple[SocketCmd, ...]:
        match self._state:
            case ConnectingState(conn_gen=gen, backoff_attempt=attempt):
                return self._close_and_backoff(gen, now_ns, attempt)
            case ConnectedState(conn_gen=gen):
                return self._close_and_backoff(gen, now_ns, 0)
            case DisconnectedState():
                return ()


class BoundedPendingWindow[P]:
    """Sorted deduplicated pending buffer strictly bounded by max_cap."""

    def __init__(self, max_cap: int) -> None:
        if max_cap <= 0:
            raise InvalidNetConfigError("max_pending_window", max_cap)
        self._max_cap = max_cap
        self._queue: deque[StreamEvent[P]] = deque()

    def __len__(self) -> int:
        return len(self._queue)

    def __bool__(self) -> bool:
        return bool(self._queue)

    def peek(self) -> StreamEvent[P] | None:
        return self._queue[0] if self._queue else None

    def popleft(self) -> StreamEvent[P]:
        return self._queue.popleft()

    def clear(self) -> None:
        self._queue.clear()

    def as_tuple(self) -> tuple[StreamEvent[P], ...]:
        return tuple(self._queue)

    def covers(self, chunk: FetchRange) -> bool:
        length = chunk.end - chunk.start + 1
        return (
            len(self._queue) >= length
            and self._queue[0].id.seqnum == chunk.start
            and self._queue[length - 1].id.seqnum == chunk.end
        )

    def insert(self, event: StreamEvent[P]) -> bool:
        seq = event.id.seqnum
        q = self._queue
        if not q or seq > q[-1].id.seqnum:
            q.append(event)
        elif seq < q[0].id.seqnum:
            q.appendleft(event)
        else:
            idx = bisect_left(q, seq, key=lambda row: row.id.seqnum)
            if q[idx].id.seqnum == seq:
                return False
            q.insert(idx, event)
        if len(q) > self._max_cap:
            _ = q.pop()
        return True


@dataclass(frozen=True, slots=True)
class OfflineMode:
    pass


@dataclass(frozen=True, slots=True)
class SubscribingMode:
    sent_at_ns: int = 0


@dataclass(frozen=True, slots=True)
class LiveMode:
    pass


@dataclass(frozen=True, slots=True)
class CatchingUpMode:
    active_req_id: ReqId
    target_range: FetchRange
    chunk_range: FetchRange
    sent_at_ns: int
    retries: int


@dataclass(frozen=True, slots=True)
class FaultedMode:
    gap: StreamGap


type TopicSyncMode = OfflineMode | SubscribingMode | LiveMode | CatchingUpMode | FaultedMode


@dataclass(frozen=True, slots=True)
class SyncStepResult[P]:
    emitted: tuple[Envelope[P], ...] = ()
    reqs: tuple[WireReq, ...] = ()
    force_reconnect: bool = False
    gap: StreamGap | None = None


class TopicSyncFsm[P]:
    """Box 2: Per-topic sequence synchronization, chunked catch-up, and fault tracking."""

    def __init__(
        self,
        topic: TopicKey,
        policy: Policy = Policy.ORDERED,
        config: NetConfig | None = None,
        *,
        cursor: int | EventId | None = None,
        from_head: bool = False,
    ) -> None:
        self._topic = topic
        self._policy = policy
        self._config = config or NetConfig()
        self._mode: TopicSyncMode = OfflineMode()
        self._restore_cursor(cursor)
        # Cursorless ORDERED only: anchor at the SubAck head instead of replaying from seq 1.
        self._from_head = from_head
        # Consecutive SubAck/fetch timeouts; survives reconnects (RFC 6298 §5.5 backoff).
        self._timeouts = 0
        self._next_req_id: ReqId = 1
        self._pending: BoundedPendingWindow[P] = BoundedPendingWindow(
            self._config.max_pending_window
        )
        self._counters = _SyncCounters()

    def _restore_cursor(self, cursor: int | EventId | None) -> None:
        if isinstance(cursor, EventId) and cursor.topic != self._topic:
            raise TopicMismatchError(self._topic, cursor.topic)
        self._epoch = cursor.epoch if isinstance(cursor, EventId) else None
        self._last_seq = cursor.seqnum if isinstance(cursor, EventId) else cursor or 0
        self._anchored = cursor is not None
        self._last_ts_ns = 0
        self._observed_head = self._last_seq

    @property
    def telemetry(self) -> SyncTelemetry:
        return self._counters.snapshot()

    @property
    def topic(self) -> TopicKey:
        return self._topic

    @property
    def policy(self) -> Policy:
        return self._policy

    @property
    def mode(self) -> TopicSyncMode:
        return self._mode

    @property
    def last_seq(self) -> int:
        return self._last_seq

    @property
    def pending_len(self) -> int:
        return len(self._pending)

    @property
    def health(self) -> StreamHealth:
        match self._mode:
            case FaultedMode():
                return StreamHealth.FAULTED
            case OfflineMode():
                return StreamHealth.OFFLINE
            case SubscribingMode() | CatchingUpMode():
                return StreamHealth.SYNCING
            case LiveMode():
                return StreamHealth.HEALTHY

    def _alloc_req_id(self) -> ReqId:
        req_id = self._next_req_id
        self._next_req_id += 1
        return req_id

    @property
    def current_head(self) -> EventId | None:
        if (
            self._policy is Policy.ORDERED
            and self._epoch is not None
            and self.health is StreamHealth.HEALTHY
            and self._last_seq > 0
            and self._last_seq == self._observed_head
        ):
            return EventId(self._epoch, self._topic, self._last_seq)
        return None

    def on_transport_up(self, now_ns: int = 0) -> tuple[WireReq, ...]:
        if isinstance(self._mode, FaultedMode):
            return ()
        self._mode = SubscribingMode(now_ns)
        cursor = self._last_seq if self._last_seq > 0 else None
        return (SubscribeReq(self._topic, cursor),)

    def on_transport_down(self) -> None:
        if not isinstance(self._mode, FaultedMode):
            self._mode = OfflineMode()

    def operator_reset(
        self, *, cursor: int | EventId | None = None, transport_up: bool = False, now_ns: int = 0
    ) -> SyncStepResult[P]:
        self._restore_cursor(cursor)
        self._pending.clear()
        self._timeouts = 0
        if transport_up:
            self._mode = SubscribingMode(now_ns)
            sub_cursor = self._last_seq if self._last_seq > 0 else None
            return SyncStepResult(reqs=(SubscribeReq(self._topic, sub_cursor),))
        self._mode = OfflineMode()
        return SyncStepResult()

    def on_tick(self, now_ns: int) -> SyncStepResult[P]:
        timeout_ns = self._config.fetch_timeout_ns << min(self._timeouts, 6)
        match self._mode:
            case SubscribingMode(sent_at_ns=sent_at):
                if now_ns - sent_at < timeout_ns:
                    return SyncStepResult()
                self._timeouts += 1
                return SyncStepResult(force_reconnect=True)
            case CatchingUpMode(
                target_range=target,
                chunk_range=chunk,
                sent_at_ns=sent_at,
                retries=retries,
            ):
                if now_ns - sent_at < timeout_ns:
                    return SyncStepResult()
                self._timeouts += 1
                if retries >= self._config.max_fetch_retries:
                    return SyncStepResult(force_reconnect=True)
                req_id = self._alloc_req_id()
                self._counters.fetch_retries += 1
                self._counters.fetch_chunks_sent += 1
                self._mode = CatchingUpMode(
                    active_req_id=req_id,
                    target_range=target,
                    chunk_range=chunk,
                    sent_at_ns=now_ns,
                    retries=retries + 1,
                )
                return SyncStepResult(reqs=(FetchRpcReq(req_id, chunk),))
            case _:
                return SyncStepResult()

    def on_wire(self, msg: WireMsg[P], now_ns: int) -> SyncStepResult[P]:
        self._counters.frames_ingested += 1
        if isinstance(self._mode, FaultedMode):
            return SyncStepResult(gap=self._mode.gap)
        match msg:
            case SubAck():
                return self._on_sub_ack(msg, now_ns)
            case WireEvent(event=event):
                return self._on_event(event, now_ns)
            case WireHeartbeat(hb=hb):
                return self._on_heartbeat(hb, now_ns)
            case FetchReplyMsg(req_id=req_id, reply=reply):
                return self._on_fetch_reply(req_id, reply, now_ns)

    def _record_emission(self, mode: EmissionMode) -> None:
        if mode is EmissionMode.LIVE:
            self._counters.frames_emitted_live += 1
        else:
            self._counters.frames_emitted_replay += 1

    def _buffer_event(self, event: StreamEvent[P]) -> None:
        if not self._pending.insert(event):
            self._counters.duplicates_dropped += 1
        elif len(self._pending) > self._counters.peak_pending_len:
            self._counters.peak_pending_len = len(self._pending)

    def _check_epoch(self, epoch: int, now_ns: int) -> SyncStepResult[P] | None:
        if self._epoch is None:
            self._epoch = epoch
            return None
        if epoch == self._epoch:
            return None
        # Live frame from another epoch: drop it. A newer one triggers a re-handshake whose
        # SubAck rolls the epoch; an older one is a zombie.
        self._counters.stale_req_dropped += 1
        if epoch < self._epoch or isinstance(self._mode, SubscribingMode):
            return SyncStepResult()
        return SyncStepResult(reqs=self.on_transport_up(now_ns))

    def _fault(self, seq: int, reason: GapReason) -> SyncStepResult[P]:
        self._counters.gaps_detected += 1
        gap = StreamGap(self._epoch or 0, self._topic, seq, reason)
        self._mode = FaultedMode(gap)
        return SyncStepResult(gap=gap)

    def _on_sub_ack(self, ack: SubAck, now_ns: int) -> SyncStepResult[P]:
        if ack.topic != self._topic:
            raise TopicMismatchError(self._topic, ack.topic)
        if not isinstance(self._mode, SubscribingMode):
            self._counters.stale_req_dropped += 1
            return SyncStepResult()
        gap = None
        if self._epoch is not None and ack.epoch < self._epoch:
            # Epochs only move forward (fresh_epoch is a clock): an older one is a stale publisher.
            return self._fault(self._last_seq + 1, GapReason.EPOCH_MISMATCH)
        if self._epoch is not None and ack.epoch != self._epoch:
            # Source restarted: drop old-epoch state and start the new epoch from seq 1 (or head).
            self._pending.clear()
            self._restore_cursor(None if self._from_head else EventId(ack.epoch, self._topic, 0))
            gap = StreamGap(ack.epoch, self._topic, 1, GapReason.EPOCH_ROLLOVER)
        self._epoch = ack.epoch
        self._timeouts = 0
        if self._policy is Policy.ORDERED and self._last_seq > ack.latest_seqnum:
            return self._fault(ack.latest_seqnum + 1, GapReason.CURSOR_AHEAD)
        self._mode = LiveMode()
        if self._policy is not Policy.ORDERED:
            return SyncStepResult(gap=gap)
        if self._from_head and not self._anchored:
            self._anchor_at_head(ack.latest_seqnum)
        # The first SubAck anchors a cursorless topic: a lost first frame is fetched, not skipped.
        self._anchored = True
        self._observed_head = max(self._observed_head, ack.latest_seqnum)
        return replace(self._drain_pending(now_ns, anchored=True), gap=gap)

    def _anchor_at_head(self, head: int) -> None:
        # observed_head is raised to head by the caller; rows buffered past head stay the frontier.
        self._last_seq = head
        self._anchored = True
        while (first := self._pending.peek()) is not None and first.id.seqnum <= head:
            _ = self._pending.popleft()

    def _on_event(self, event: StreamEvent[P], now_ns: int) -> SyncStepResult[P]:
        if event.id.topic != self._topic:
            raise TopicMismatchError(self._topic, event.id.topic)
        if (res := self._check_epoch(event.id.epoch, now_ns)) is not None:
            return res
        if self._policy is Policy.UNORDERED:
            self._last_seq = max(self._last_seq, event.id.seqnum)
            self._record_emission(EmissionMode.LIVE)
            return SyncStepResult(emitted=(Envelope(event, EmissionMode.LIVE),))
        if event.id.seqnum <= self._last_seq:
            self._counters.duplicates_dropped += 1
            return SyncStepResult()
        if self._policy is Policy.LATEST_ONLY:
            return self._apply_latest_only(event)
        self._observed_head = max(self._observed_head, event.id.seqnum)
        self._buffer_event(event)
        if isinstance(self._mode, SubscribingMode):
            return SyncStepResult()
        if isinstance(self._mode, CatchingUpMode):
            chunk = self._mode.chunk_range
            if event.id.seqnum > chunk.end or not self._pending.covers(chunk):
                return SyncStepResult()
            self._timeouts = 0
            return self._drain_pending(now_ns, anchored=True, recovering=True)
        return self._drain_pending(now_ns)

    def _apply_latest_only(self, event: StreamEvent[P]) -> SyncStepResult[P]:
        if event.ts_ns < self._last_ts_ns:
            self._counters.time_regressions += 1
        self._last_seq = event.id.seqnum
        self._last_ts_ns = max(self._last_ts_ns, event.ts_ns)
        if isinstance(self._mode, SubscribingMode):
            self._mode = LiveMode()
        self._record_emission(EmissionMode.LIVE)
        return SyncStepResult(emitted=(Envelope(event, EmissionMode.LIVE),))

    def _on_heartbeat(self, hb: Heartbeat, now_ns: int) -> SyncStepResult[P]:
        if hb.topic != self._topic:
            raise TopicMismatchError(self._topic, hb.topic)
        if (res := self._check_epoch(hb.epoch, now_ns)) is not None:
            return res
        if self._policy is Policy.ORDERED:
            self._observed_head = max(self._observed_head, hb.latest_seqnum)
            if isinstance(self._mode, LiveMode) and self._observed_head > self._last_seq:
                return self._drain_pending(now_ns, anchored=True)
        return SyncStepResult()

    def _on_fetch_reply(
        self, req_id: ReqId, reply: FetchReply[P], now_ns: int
    ) -> SyncStepResult[P]:
        del req_id  # Accepted by range: a late reply to an earlier retry is still valid.
        if not isinstance(self._mode, CatchingUpMode) or reply.request != self._mode.chunk_range:
            self._counters.stale_req_dropped += 1
            return SyncStepResult()
        self._timeouts = 0
        return self._apply_reply(reply, now_ns)

    def _apply_reply(self, reply: FetchReply[P], now_ns: int) -> SyncStepResult[P]:
        chunk = reply.request
        # A reply has its own bounded chunk. Do not evict pending live data to store it.
        rows: dict[int, StreamEvent[P]] = {}
        for event in reply.events:
            key = event.id
            if key.epoch != chunk.epoch:
                return self._fault(chunk.start, GapReason.EPOCH_MISMATCH)
            if key.topic != chunk.topic or not chunk.start <= key.seqnum <= chunk.end:
                return self._fault(chunk.start, GapReason.INVALID_REPLY)
            if key.seqnum in rows:
                self._counters.duplicates_dropped += 1
            else:
                rows[key.seqnum] = event
        for event in self._pending.as_tuple():
            if event.id.seqnum > chunk.end:
                break
            rows[event.id.seqnum] = event
        batch: list[StreamEvent[P]] = []
        for seq in range(chunk.start, chunk.end + 1):
            if seq not in rows:
                return self._fault(seq, GapReason.EVICTED)
            batch.append(rows[seq])
        while (first := self._pending.peek()) is not None and first.id.seqnum <= chunk.end:
            _ = self._pending.popleft()
        return self._drain_pending(now_ns, anchored=True, recovering=True, batch=batch)

    def _start_catchup(self, target: FetchRange, now_ns: int) -> SyncStepResult[P]:
        chunk_end = min(target.end, target.start + self._config.max_fetch_chunk - 1)
        chunk = FetchRange(target.epoch, target.topic, target.start, chunk_end)
        req_id = self._alloc_req_id()
        self._counters.fetch_chunks_sent += 1
        self._mode = CatchingUpMode(req_id, target, chunk, now_ns, 0)
        return SyncStepResult(reqs=(FetchRpcReq(req_id, chunk),))

    def _drain_pending(
        self,
        now_ns: int,
        *,
        anchored: bool = False,
        recovering: bool = False,
        batch: list[StreamEvent[P]] | None = None,
    ) -> SyncStepResult[P]:
        rows: list[StreamEvent[P]] = [] if batch is None else batch
        expected = rows[-1].id.seqnum + 1 if rows else self._last_seq + 1
        first = self._pending.peek()
        if not (anchored or self._anchored) and self._last_seq == 0 and first is not None:
            expected = first.id.seqnum
        while (first := self._pending.peek()) is not None and first.id.seqnum == expected:
            rows.append(self._pending.popleft())
            expected += 1
        timestamp = self._last_ts_ns
        for event in rows:
            if event.ts_ns < timestamp:
                self._counters.time_regressions += 1
            timestamp = max(timestamp, event.ts_ns)
        if rows:
            self._last_seq = rows[-1].id.seqnum
            self._last_ts_ns = timestamp
        reqs: tuple[WireReq, ...] = ()
        if self._last_seq < self._observed_head:
            self._counters.gaps_detected += 1
            end = first.id.seqnum - 1 if first is not None else self._observed_head
            target = FetchRange(self._epoch or 0, self._topic, self._last_seq + 1, end)
            reqs = self._start_catchup(target, now_ns).reqs
        else:
            self._mode = LiveMode()
        tail_mode = EmissionMode.REPLAY_FRONTIER if recovering else EmissionMode.LIVE
        emitted: list[Envelope[P]] = []
        for event in rows:
            mode = (
                tail_mode
                if event.id.seqnum == self._observed_head
                else EmissionMode.REPLAY_HISTORICAL
            )
            self._record_emission(mode)
            emitted.append(Envelope(event, mode))
        return SyncStepResult(emitted=tuple(emitted), reqs=reqs)


@dataclass(frozen=True, slots=True)
class Tick:
    now_ns: int


@dataclass(frozen=True, slots=True)
class ConnOpened:
    conn_gen: ConnGen
    now_ns: int


@dataclass(frozen=True, slots=True)
class ConnClosed:
    conn_gen: ConnGen
    now_ns: int


@dataclass(frozen=True, slots=True)
class RxWire[P]:
    conn_gen: ConnGen
    msg: WireMsg[P]
    now_ns: int


@dataclass(frozen=True, slots=True)
class OperatorReset:
    now_ns: int
    topic: TopicKey | None = None
    cursor: int | EventId | None = None


type NodeInput[P] = Tick | ConnOpened | ConnClosed | RxWire[P] | OperatorReset


@dataclass(frozen=True, slots=True)
class NodeStep[P]:
    socket_cmds: tuple[SocketCmd, ...]
    emitted: tuple[Envelope[P], ...]
    health: StreamHealth
    gap: StreamGap | None


@dataclass(frozen=True, slots=True)
class MuxStep[P]:
    socket_cmds: tuple[SocketCmd, ...]
    emitted: tuple[Envelope[P], ...]
    health_by_topic: dict[TopicKey, StreamHealth]
    gaps: tuple[StreamGap, ...]


def _msg_topic[P](msg: WireMsg[P]) -> TopicKey:
    match msg:
        case SubAck(topic=topic):
            return topic
        case WireEvent(event=event):
            return event.id.topic
        case WireHeartbeat(hb=hb):
            return hb.topic
        case FetchReplyMsg(reply=reply):
            return reply.request.topic


class NetTopicMux[P]:
    """Multiplex N independent TopicSyncFsm instances over one TransportSessionFsm."""

    def __init__(self, config: NetConfig | None = None) -> None:
        self._config = config or NetConfig()
        self._transport: TransportSessionFsm[P] = TransportSessionFsm(self._config)
        self._topics: dict[TopicKey, TopicSyncFsm[P]] = {}

    @property
    def transport(self) -> TransportSessionFsm[P]:
        return self._transport

    @property
    def telemetry(self) -> SyncTelemetry:
        snaps = [fsm.telemetry for fsm in self._topics.values()]
        return SyncTelemetry(
            frames_ingested=sum(s.frames_ingested for s in snaps),
            frames_emitted_live=sum(s.frames_emitted_live for s in snaps),
            frames_emitted_replay=sum(s.frames_emitted_replay for s in snaps),
            duplicates_dropped=sum(s.duplicates_dropped for s in snaps),
            zombie_gen_dropped=self._transport.zombie_gen_dropped,
            stale_req_dropped=sum(s.stale_req_dropped for s in snaps),
            gaps_detected=sum(s.gaps_detected for s in snaps),
            fetch_chunks_sent=sum(s.fetch_chunks_sent for s in snaps),
            fetch_retries=sum(s.fetch_retries for s in snaps),
            reconnects=self._transport.reconnects,
            peak_pending_len=max((s.peak_pending_len for s in snaps), default=0),
            time_regressions=sum(s.time_regressions for s in snaps),
        )

    def register(
        self,
        topic: TopicKey,
        policy: Policy = Policy.ORDERED,
        *,
        cursor: int | EventId | None = None,
        from_head: bool = False,
    ) -> TopicSyncFsm[P]:
        fsm: TopicSyncFsm[P] = TopicSyncFsm(
            topic, policy, self._config, cursor=cursor, from_head=from_head
        )
        self._topics[topic] = fsm
        return fsm

    def topic_fsm(self, topic: TopicKey) -> TopicSyncFsm[P]:
        if topic not in self._topics:
            raise UnregisteredTopicError(topic)
        return self._topics[topic]

    def step(self, event: NodeInput[P]) -> MuxStep[P]:
        match event:
            case Tick(now_ns=now_ns):
                return self._on_tick(now_ns)
            case ConnOpened(conn_gen=gen, now_ns=now_ns):
                return self._on_conn_opened(gen, now_ns)
            case ConnClosed(conn_gen=gen, now_ns=now_ns):
                return self._on_conn_closed(gen, now_ns)
            case RxWire(conn_gen=gen, msg=msg, now_ns=now_ns):
                return self._on_rx_wire(gen, msg, now_ns)
            case OperatorReset(now_ns=now_ns, topic=topic, cursor=cursor):
                return self._on_operator_reset(now_ns, topic, cursor)

    def _on_tick(self, now_ns: int) -> MuxStep[P]:
        cmds = list(self._transport.on_tick(now_ns))
        if not self._transport.is_connected:
            for fsm in self._topics.values():
                fsm.on_transport_down()
            return self._build_step(cmds, (), ())
        reqs: list[WireReq] = []
        gaps: list[StreamGap] = []
        need_reconnect = False
        for fsm in self._topics.values():
            res = fsm.on_tick(now_ns)
            reqs.extend(res.reqs)
            if res.gap is not None:
                gaps.append(res.gap)
            if res.force_reconnect:
                need_reconnect = True
        if need_reconnect:
            cmds.extend(self._transport.force_reconnect(now_ns))
            for fsm in self._topics.values():
                fsm.on_transport_down()
        elif self._transport.conn_gen is not None:
            gen = self._transport.conn_gen
            cmds.extend(SendWire(gen, req) for req in reqs)
        return self._build_step(cmds, (), gaps)

    def _on_conn_opened(self, gen: ConnGen, now_ns: int) -> MuxStep[P]:
        opening = isinstance(self._transport.state, ConnectingState)
        cmds = list(self._transport.on_conn_opened(gen, now_ns))
        if opening and self._transport.is_connected and self._transport.conn_gen == gen:
            for fsm in self._topics.values():
                cmds.extend(SendWire(gen, req) for req in fsm.on_transport_up(now_ns))
        return self._build_step(cmds, (), ())

    def _on_conn_closed(self, gen: ConnGen, now_ns: int) -> MuxStep[P]:
        cmds = self._transport.on_conn_closed(gen, now_ns)
        if not self._transport.is_connected:
            for fsm in self._topics.values():
                fsm.on_transport_down()
        return self._build_step(list(cmds), (), ())

    def _on_rx_wire(self, gen: ConnGen, msg: WireMsg[P], now_ns: int) -> MuxStep[P]:
        if not self._transport.on_rx_wire(gen, now_ns):
            return self._build_step([], (), ())
        topic = _msg_topic(msg)
        fsm = self._topics.get(topic)
        if fsm is None:
            return self._build_step([], (), ())
        res = fsm.on_wire(msg, now_ns)
        cmds: list[SocketCmd] = []
        if res.force_reconnect:
            cmds.extend(self._transport.force_reconnect(now_ns))
            for child in self._topics.values():
                child.on_transport_down()
        else:
            cmds.extend(SendWire(gen, req) for req in res.reqs)
        gaps = (res.gap,) if res.gap is not None else ()
        return self._build_step(cmds, res.emitted, gaps)

    def _on_operator_reset(
        self, now_ns: int, topic: TopicKey | None, cursor: int | EventId | None
    ) -> MuxStep[P]:
        targets = [self.topic_fsm(topic)] if topic is not None else list(self._topics.values())
        cmds: list[SocketCmd] = []
        gen = self._transport.conn_gen
        up = self._transport.is_connected
        for fsm in targets:
            res = fsm.operator_reset(cursor=cursor, transport_up=up, now_ns=now_ns)
            if up and gen is not None:
                cmds.extend(SendWire(gen, req) for req in res.reqs)
        return self._build_step(cmds, (), ())

    def _build_step(
        self,
        cmds: list[SocketCmd],
        emitted: tuple[Envelope[P], ...],
        gaps: tuple[StreamGap, ...] | list[StreamGap],
    ) -> MuxStep[P]:
        health = {t: fsm.health for t, fsm in self._topics.items()}
        return MuxStep(
            socket_cmds=tuple(cmds),
            emitted=emitted,
            health_by_topic=health,
            gaps=tuple(gaps),
        )


class ProdNetNode[P]:
    """Single-topic composite network node."""

    def __init__(
        self,
        topic: TopicKey,
        policy: Policy = Policy.ORDERED,
        config: NetConfig | None = None,
        *,
        cursor: int | EventId | None = None,
        from_head: bool = False,
    ) -> None:
        self._topic = topic
        self._mux: NetTopicMux[P] = NetTopicMux(config)
        self._fsm = self._mux.register(topic, policy, cursor=cursor, from_head=from_head)

    @property
    def topic(self) -> TopicKey:
        return self._topic

    @property
    def health(self) -> StreamHealth:
        return self._fsm.health

    @property
    def last_seq(self) -> int:
        return self._fsm.last_seq

    @property
    def current_head(self) -> EventId | None:
        return self._fsm.current_head

    @property
    def pending_len(self) -> int:
        return self._fsm.pending_len

    @property
    def transport(self) -> TransportSessionFsm[P]:
        return self._mux.transport

    @property
    def telemetry(self) -> SyncTelemetry:
        return self._mux.telemetry

    def step(self, event: NodeInput[P]) -> NodeStep[P]:
        mux_step = self._mux.step(event)
        gap = mux_step.gaps[0] if mux_step.gaps else None
        return NodeStep(
            socket_cmds=mux_step.socket_cmds,
            emitted=mux_step.emitted,
            health=mux_step.health_by_topic[self._topic],
            gap=gap,
        )


class SplitMix64:
    """Deterministic 64-bit PRNG for simulation testing."""

    def __init__(self, seed: int) -> None:
        self._state = seed & 0xFFFFFFFFFFFFFFFF

    def next_u64(self) -> int:
        self._state = (self._state + 0x9E3779B97F4A7C15) & 0xFFFFFFFFFFFFFFFF
        z = self._state
        z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & 0xFFFFFFFFFFFFFFFF
        z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & 0xFFFFFFFFFFFFFFFF
        return z ^ (z >> 31)

    def next_float(self) -> float:
        return (self.next_u64() >> 11) / (1 << 53)

    def randint(self, lo: int, hi: int) -> int:
        return lo + (self.next_u64() % (hi - lo + 1))

    def chance(self, prob: float) -> bool:
        return self.next_float() < prob


class NetServerNode[P]:
    """Multi-topic server node for deterministic network simulation."""

    def __init__(
        self,
        epoch: int,
        *,
        page_size: int = 256,
        max_pages: int = 64,
    ) -> None:
        self.epoch = epoch
        self._page_size = page_size
        self._max_pages = max_pages
        self._topics: dict[TopicKey, ServerNode[P]] = {}

    def register(self, topic: TopicKey, *, warm_store: WarmStore[P] | None = None) -> ServerNode[P]:
        node: ServerNode[P] = ServerNode(
            self.epoch,
            topic,
            page_size=self._page_size,
            max_pages=self._max_pages,
            warm_store=warm_store,
        )
        self._topics[topic] = node
        return node

    def publish(self, topic: TopicKey, ts_ns: int, payload: P) -> StreamEvent[P]:
        return self._topics[topic].publish(ts_ns, payload)

    def heartbeat(self, topic: TopicKey, ts_ns: int) -> Heartbeat:
        return self._topics[topic].heartbeat(ts_ns)

    def handle_req(self, req: WireReq) -> WireMsg[P]:
        match req:
            case SubscribeReq(topic=topic):
                node = self._topics[topic]
                return SubAck(node.epoch, topic, node.latest_seqnum)
            case FetchRpcReq(req_id=req_id, range=rng):
                node = self._topics[rng.topic]
                return FetchReplyMsg(req_id, node.fetch(rng))


@dataclass(frozen=True, slots=True)
class ChaosConfig:
    drop_prob: float = 0.08
    dup_prob: float = 0.05
    reorder_prob: float = 0.15
    disconnect_prob: float = 0.02
    blackhole_prob: float = 0.01
    fetch_drop_prob: float = 0.08
    min_delay_ns: int = 10_000_000
    max_delay_ns: int = 80_000_000


@dataclass(slots=True)
class _QueuedFrame[P]:
    deliver_at_ns: int
    conn_gen: ConnGen
    msg: WireMsg[P]


@dataclass(slots=True)
class AdversarialNetwork[P]:
    """Deterministic adversarial network simulator for chaos trials."""

    rng: SplitMix64
    chaos: ChaosConfig
    server: NetServerNode[P]
    active_gen: ConnGen | None = None
    blackholed: bool = False
    _inbox: list[_QueuedFrame[P]] = field(default_factory=list)
    _pending_opens: list[tuple[int, ConnGen]] = field(default_factory=list)

    def apply_cmds(self, cmds: tuple[SocketCmd, ...], now_ns: int) -> None:
        for cmd in cmds:
            match cmd:
                case OpenSocket(conn_gen=gen):
                    delay = self.rng.randint(self.chaos.min_delay_ns, self.chaos.max_delay_ns)
                    self._pending_opens.append((now_ns + delay, gen))
                case CloseSocket(conn_gen=gen):
                    if self.active_gen == gen:
                        self.active_gen = None
                        self.blackholed = False
                case SendWire(conn_gen=gen, req=req):
                    if self.active_gen == gen and not self.blackholed:
                        if isinstance(req, FetchRpcReq) and self.rng.chance(
                            self.chaos.fetch_drop_prob
                        ):
                            continue
                        reply = self.server.handle_req(req)
                        self._schedule_wire(gen, reply, now_ns)

    def broadcast_wire(self, msg: WireMsg[P], now_ns: int) -> None:
        if self.active_gen is None or self.blackholed:
            return
        self._schedule_wire(self.active_gen, msg, now_ns)

    def _schedule_wire(self, gen: ConnGen, msg: WireMsg[P], now_ns: int) -> None:
        if self.rng.chance(self.chaos.drop_prob):
            return
        delay = self.rng.randint(self.chaos.min_delay_ns, self.chaos.max_delay_ns)
        if self.rng.chance(self.chaos.reorder_prob):
            delay += self.rng.randint(self.chaos.min_delay_ns, self.chaos.max_delay_ns * 2)
        self._inbox.append(_QueuedFrame(now_ns + delay, gen, msg))
        if self.rng.chance(self.chaos.dup_prob):
            dup_delay = delay + self.rng.randint(1, self.chaos.min_delay_ns)
            self._inbox.append(_QueuedFrame(now_ns + dup_delay, gen, msg))

    def step_network(self, now_ns: int) -> list[NodeInput[P]]:
        inputs: list[NodeInput[P]] = []
        remaining_opens: list[tuple[int, ConnGen]] = []
        for open_at, gen in self._pending_opens:
            if open_at <= now_ns:
                self.active_gen = gen
                self.blackholed = False
                inputs.append(ConnOpened(gen, now_ns))
            else:
                remaining_opens.append((open_at, gen))
        self._pending_opens = remaining_opens

        if self.active_gen is not None:
            if self.rng.chance(self.chaos.disconnect_prob):
                gen = self.active_gen
                self.active_gen = None
                self.blackholed = False
                inputs.append(ConnClosed(gen, now_ns))
            elif self.rng.chance(self.chaos.blackhole_prob):
                self.blackholed = True

        due: list[_QueuedFrame[P]] = []
        later: list[_QueuedFrame[P]] = []
        for frame in self._inbox:
            if frame.deliver_at_ns <= now_ns:
                due.append(frame)
            else:
                later.append(frame)
        self._inbox = later
        inputs.extend(RxWire(frame.conn_gen, frame.msg, now_ns) for frame in due)
        return inputs


@dataclass(frozen=True, slots=True)
class ChaosTrialResult[P]:
    seed: int
    published_count: int
    delivered: tuple[Envelope[P], ...]
    final_health: StreamHealth
    gap: StreamGap | None


def run_chaos_trial(
    seed: int,
    *,
    num_events: int = 120,
    chaos: ChaosConfig | None = None,
    config: NetConfig | None = None,
) -> ChaosTrialResult[int]:
    """Run a deterministic single-topic chaos trial and return delivery & health results."""
    rng = SplitMix64(seed)
    topic = TopicKey("SZ", "SZSE", "000001", "TICK")
    server: NetServerNode[int] = NetServerNode(epoch=1, page_size=64, max_pages=64)
    _ = server.register(topic)
    net_cfg = config or NetConfig(
        connect_timeout_ns=200_000_000,
        liveness_ttl_ns=600_000_000,
        fetch_timeout_ns=150_000_000,
        max_fetch_retries=2,
        max_fetch_chunk=32,
        max_pending_window=512,
        backoff_base_ns=20_000_000,
        backoff_max_ns=200_000_000,
    )
    node: ProdNetNode[int] = ProdNetNode(topic, Policy.ORDERED, net_cfg)
    net: AdversarialNetwork[int] = AdversarialNetwork(rng, chaos or ChaosConfig(), server)

    delivered: list[Envelope[int]] = []
    gap: StreamGap | None = None
    tick_ns = 50_000_000
    now_ns = 0

    for idx in range(num_events + 120):
        now_ns += tick_ns
        if idx < num_events:
            ev = server.publish(topic, now_ns, idx + 1)
            net.broadcast_wire(WireEvent(ev), now_ns)
        elif idx % 4 == 0:
            hb = server.heartbeat(topic, now_ns)
            net.broadcast_wire(WireHeartbeat(hb), now_ns)

        for net_ev in [*net.step_network(now_ns), Tick(now_ns)]:
            step = node.step(net_ev)
            net.apply_cmds(step.socket_cmds, now_ns)
            delivered.extend(step.emitted)
            if step.gap is not None:
                gap = step.gap

    return ChaosTrialResult(
        seed=seed,
        published_count=num_events,
        delivered=tuple(delivered),
        final_health=node.health,
        gap=gap,
    )
