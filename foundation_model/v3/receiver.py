"""Compose the existing ordered FSM with authority evidence and a one-shot sink fence."""

from collections.abc import Callable

from ..core import EventId, FetchRange, FetchReply, Heartbeat, StreamEvent, StreamHealth
from ..net_fsm import (
    ConnOpened,
    FetchReplyMsg,
    FetchRpcReq,
    NetConfig,
    NodeStep,
    ProdNetNode,
    RxWire,
    SendWire,
    SubAck,
    Tick,
    WireEvent,
    WireHeartbeat,
)
from ..signals import AgeBudget, SignalModel, SignalProcessor
from .delivery import Frame
from .gateway import LinkBudget, RamGateway, Result


class Receiver[P, S]:
    """One ordered leg on an established stream. Keep one instance per consumer.

    A checkpoint is the model *after* folding its cursor. The caller owns transport
    and invokes receive, announce and repair independently. No waiting in the FSM.
    """

    def __init__(
        self,
        cursor: EventId,
        model: SignalModel[P, S],
        budget: AgeBudget,
        *,
        chunk: int = 64,
        pending: int = 256,
        last_ts_ns: int = 0,
        clock: Callable[[], int] | None = None,
    ) -> None:
        self._config = NetConfig(max_fetch_chunk=chunk, max_pending_window=pending)
        self._budget = budget
        self._clock = clock
        self._start(cursor, model, last_ts_ns)

    def _start(self, cursor: EventId, model: SignalModel[P, S], last_ts_ns: int) -> None:
        if not (
            0 <= cursor.seqnum < (1 << 64) - 1
            and 0 <= cursor.epoch < 1 << 64
            and 0 <= last_ts_ns < 1 << 63
        ):
            message = "invalid checkpoint"
            raise ValueError(message)
        self._cursor = cursor
        self._last_ts = last_ts_ns
        self._observed_ts = last_ts_ns
        self._last_event: StreamEvent[P] | None = None
        self._future: tuple[int, int, int] | None = None
        self._suspended = False
        self._processor = SignalProcessor(model, cursor=cursor)
        self._node = ProdNetNode[P](cursor.topic, config=self._config, cursor=cursor)
        self._node.step(Tick(0))
        self._node.step(ConnOpened(1, 1))
        self._node.step(RxWire(1, SubAck(cursor.epoch, cursor.topic, cursor.seqnum), 2))
        self._head = cursor.seqnum
        self._veto = cursor.seqnum
        self._blocked = False
        self._request: FetchRpcReq | None = None
        self._candidate: tuple[EventId, S] | None = None

    @property
    def cursor(self) -> EventId:
        return self._cursor

    @property
    def head(self) -> int:
        return self._head

    @property
    def health(self) -> StreamHealth:
        if self._blocked:
            return StreamHealth.FAULTED
        if self._suspended:
            return StreamHealth.OFFLINE
        if self._cursor.seqnum < self._head or self._cursor.seqnum <= self._veto:
            return StreamHealth.SYNCING
        return self._node.health

    @property
    def missing(self) -> FetchRange | None:
        return self.pending_request.range if self.pending_request else None

    @property
    def pending_request(self) -> FetchRpcReq | None:
        """An adapter can send this asynchronously. Retry the same ID after a timeout."""
        return None if self._suspended else self._request

    def suspend(self) -> None:
        """Transport outage. Keep state, but revoke uncommitted work."""
        self._candidate = None
        self._suspended = True
        self._veto = max(self._veto, self._cursor.seqnum)

    def resume(self, available: EventId, now_ns: int) -> bool:
        """An authoritative same-session acknowledgement can restart ordered recovery."""
        if (
            not self._admit(available, available.seqnum)
            or not self._suspended
            or self._blocked
            or available.seqnum < self._head
        ):
            return False
        self._suspended = False
        self.announce(available, now_ns)
        return not self._blocked

    def freeze(self) -> None:
        self._blocked = True
        self._candidate = None
        self._request = None

    def reset_epoch(self, epoch: int, model: SignalModel[P, S]) -> bool:
        future = self._future
        if epoch <= self._cursor.epoch or (future and epoch < future[0]):
            return False
        self._start(EventId(epoch, self._cursor.topic, 0), model, 0)
        if future and epoch == future[0]:
            _, self._head, self._observed_ts = future
        return True

    def restore(self, cursor: EventId, model: SignalModel[P, S], last_ts_ns: int) -> bool:
        """Only an authoritative checkpoint of this consumer's state may skip a prefix."""
        if (
            not self._same_stream(cursor)
            or cursor.seqnum <= self._cursor.seqnum
            or cursor.seqnum < self._head
            or self._future is not None
            or self._suspended
            or last_ts_ns < self._observed_ts
        ):
            return False
        self._start(cursor, model, last_ts_ns)
        return True

    def _same_stream(self, key: EventId) -> bool:
        return key.topic == self._cursor.topic and key.epoch == self._cursor.epoch

    def _admit(self, key: EventId, head: int, ts: int = 0) -> bool:
        if key.topic != self._cursor.topic or key.epoch < self._cursor.epoch:
            return False
        if not 0 <= head < (1 << 64) - 1:
            self.freeze()
            return False
        if key.epoch == self._cursor.epoch:
            return True
        self.freeze()
        if self._future is None or key.epoch > self._future[0]:
            self._future = (key.epoch, head, ts)
        elif key.epoch == self._future[0]:
            self._future = (key.epoch, max(head, self._future[1]), max(ts, self._future[2]))
        return False

    def _conflict(self, frame: Frame[P]) -> bool:
        saved = (
            self._last_event
            if frame.event.id == self._cursor
            else self._node.pending_event(frame.event.id.seqnum)
        )
        return saved is not None and saved != frame.event

    def _observe(self, frame: Frame[P]) -> None:
        self._head = max(self._head, frame.head)
        self._observed_ts = max(self._observed_ts, frame.event.ts_ns)
        if not frame.valid:
            self._veto = max(self._veto, frame.event.id.seqnum)

    def receive(self, frame: Frame[P], now_ns: int) -> tuple[Frame[P], ...]:
        if not self._admit(frame.event.id, frame.head, frame.event.ts_ns) or self._suspended:
            return ()
        self._observe(frame)
        if self._blocked:
            return ()
        if self._conflict(frame):
            self.freeze()
            return ()
        return self._apply(self._node.step(RxWire(1, WireEvent(frame.event), now_ns)), now_ns)

    def announce(self, available: EventId, now_ns: int) -> tuple[Frame[P], ...]:
        """Use only the prefix the sender can serve. A frame may know a higher head."""
        if not self._admit(available, available.seqnum) or self._blocked or self._suspended:
            return ()
        self._head = max(self._head, available.seqnum)
        hb = Heartbeat(available.epoch, available.topic, available.seqnum, now_ns)
        return self._apply(self._node.step(RxWire(1, WireHeartbeat(hb), now_ns)), now_ns)

    def _apply(self, step: NodeStep[P], now_ns: int) -> tuple[Frame[P], ...]:
        if step.health is StreamHealth.FAULTED or (
            step.emitted and step.emitted[0].event.ts_ns < self._last_ts
        ):
            self.freeze()
            return ()
        if step.health is StreamHealth.HEALTHY:
            self._request = None
        for cmd in step.socket_cmds:
            if isinstance(cmd, SendWire) and isinstance(cmd.req, FetchRpcReq):
                self._request = cmd.req
        if not step.emitted:
            return ()
        tail = step.emitted[-1].event
        self._candidate = None
        self._cursor = tail.id
        self._last_ts = tail.ts_ns
        self._last_event = tail
        allow = self.health is StreamHealth.HEALTHY
        signal = self._processor.on_step(
            step,
            self._node,
            fresh=lambda env: (
                allow
                and self._budget.accepts(env.event.ts_ns, self._clock() if self._clock else now_ns)
            ),
        )
        if signal is not None:
            self._candidate = (tail.id, signal)
        return tuple(
            Frame(e.event, self._head, allow and e.event.id == tail.id) for e in step.emitted
        )

    def resolve(
        self, request: FetchRpcReq, reply: tuple[Frame[P], ...] | Result, now_ns: int
    ) -> tuple[Frame[P], ...]:
        """Apply one correlated response atomically. Ignore delayed and superseded replies."""
        if request != self.pending_request or reply == Result.DEFER:
            return ()
        span = request.range
        if isinstance(reply, Result) or len(reply) != span.end - span.start + 1:
            self.freeze()
            return ()
        for n, frame in enumerate(reply, span.start):
            if frame.event.id != EventId(span.epoch, span.topic, n) or self._conflict(frame):
                self.freeze()
                return ()
        for frame in reply:
            self._observe(frame)
        msg = FetchReplyMsg(request.req_id, FetchReply(span, tuple(f.event for f in reply)))
        self._request = None
        return self._apply(self._node.step(RxWire(1, msg, now_ns)), now_ns)

    def repair(
        self, gateway: RamGateway[P], link: LinkBudget, now_ns: int, *, rounds: int = 8
    ) -> tuple[Frame[P], ...]:
        """Bound work per turn. DEFER preserves the request for the next scheduler tick."""
        rows: list[Frame[P]] = []
        for _ in range(rounds):
            req = self.pending_request
            if req is None:
                break
            reply = gateway.fetch(req.range, link, now_ns)
            rows.extend(self.resolve(req, reply, now_ns))
            if isinstance(reply, Result):
                break
        return tuple(rows)

    def commit(self, now_ns: int, sink: Callable[[EventId, S], None]) -> bool:
        """Authorize and consume once, immediately before the external effect."""
        candidate, self._candidate = self._candidate, None
        if candidate is None or self.health is not StreamHealth.HEALTHY:
            return False
        key, signal = candidate
        if not self._budget.current(key, self._node.current_head, self._last_ts, now_ns):
            return False
        sink(key, signal)
        return True
