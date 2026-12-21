"""Adapter for vicuna-bbg's Depth10 bus. No exchange, DB or network dependencies."""

from collections.abc import Callable
from dataclasses import dataclass
from typing import Protocol

from foundation_model import (
    AgeBudget,
    Envelope,
    EventId,
    ServerNode,
    StreamEvent,
    StreamHealth,
    TopicKey,
)
from foundation_model.v3 import (
    Delivery,
    Fanout,
    Frame,
    LinkBudget,
    Mailbox,
    RamGateway,
    Receiver,
    Window,
)

DEFAULT_WINDOW = Window(512, 256, 64, 512)


@dataclass(frozen=True, slots=True)
class Image:
    """The fields used from a Depth10 update. Prices are already normalized by PA."""

    exchange: str
    contract: str
    bid_px: tuple[float, ...]
    bid_sz: tuple[int, ...]
    ask_px: tuple[float, ...]
    ask_sz: tuple[int, ...]
    trade_px: float | None
    trade_sz: int | None
    recv_ts: int
    trades_from_bbo: bool = False


class Depth(Protocol):
    @property
    def exchange(self) -> str: ...
    @property
    def contract(self) -> str: ...
    @property
    def recv_ts(self) -> int: ...
    @property
    def trade_px(self) -> float | None: ...
    @property
    def trade_sz(self) -> int | None: ...
    @property
    def trades_from_bbo(self) -> bool: ...


@dataclass(frozen=True, slots=True)
class Trade:
    price: float
    size: int


@dataclass(frozen=True, slots=True)
class Derived:
    source: EventId
    value: float


class Flow:
    """A deliberately path-sensitive example, valid after two extracted trades."""

    def __init__(self) -> None:
        self.total = 0
        self.count = 0

    def update_state(self, env: Envelope[Trade]) -> bool:
        self.total += env.event.payload.size
        self.count += 1
        return self.count >= 2

    def evaluate_signal(self, env: Envelope[Trade]) -> Derived:
        return Derived(env.event.id, float(self.total))


class VicunaLeg[D: Depth]:
    """One catalogued (exchange, contract). Attach after the existing primary-feed filter.

    Keep the regional recorder subscribed to the original bus, including non-primary wires.
    The second feed of BBO trades must not overwrite a depth image.
    """

    def __init__(
        self,
        origin: str,
        exchange: str,
        contract: str,
        epoch: int,
        budget: AgeBudget,
        *,
        window: Window = DEFAULT_WINDOW,
    ) -> None:
        self.depth = Fanout[D](TopicKey(origin, exchange, contract, "depth"), epoch, snapshots=True)
        self.trades = Fanout[Trade](
            TopicKey(origin, exchange, contract, "trade"), epoch, snapshots=False
        )
        self.factors = Fanout[Derived](
            TopicKey(origin, "FACTOR", contract, "flow"), epoch, snapshots=True
        )
        self.epoch = epoch
        self._depth = ServerNode[D](epoch, self.depth.topic, page_size=64, max_pages=2)
        self._trades = ServerNode[Trade](epoch, self.trades.topic, page_size=64, max_pages=2)
        self._derived = ServerNode[Derived](epoch, self.factors.topic, page_size=64, max_pages=2)
        self.replay = RamGateway[Trade](self.trades.topic, epoch, window)
        self.flow = Receiver[Trade, Derived](
            EventId(epoch, self.trades.topic, 0), Flow(), budget, chunk=window.max_chunk
        )
        self._baseline: Trade | None = None
        self._seeded = False
        self._connected = True
        self._last_ts = 0

    def subscribe_depth(self, client: int) -> Mailbox[D]:
        return self.depth.subscribe(client, Delivery.LATEST_SNAPSHOT, 1)

    def disconnect(self) -> None:
        self._connected = False
        self.flow.freeze()
        self.depth.withdraw()
        self.trades.withdraw()
        self.factors.withdraw()

    def on_session(self, epoch: int) -> bool:
        """Use the source's durably allocated generation for every leg of this session."""
        if epoch <= self.epoch:
            return False
        self.disconnect()
        self.epoch = epoch
        self.depth.reset(epoch)
        self.trades.reset(epoch)
        self.factors.reset(epoch)
        self.replay.reset(epoch)
        self.flow.reset_epoch(epoch, Flow())
        self._depth = ServerNode(epoch, self.depth.topic, page_size=64, max_pages=2)
        self._trades = ServerNode(epoch, self.trades.topic, page_size=64, max_pages=2)
        self._derived = ServerNode(epoch, self.factors.topic, page_size=64, max_pages=2)
        self._seeded = False
        self._baseline = None
        self._last_ts = 0
        self._connected = True
        return True

    def deliver(
        self, depth: D, session: int, *, bbo_trade_only: bool = False
    ) -> Frame[Trade] | None:
        if (
            not self._connected
            or session != self.epoch
            or depth.exchange != self.depth.topic.exchange
            or depth.contract != self.depth.topic.symbol
        ):
            return None
        if depth.recv_ts < self._last_ts:
            self.disconnect()
            return None
        self._last_ts = depth.recv_ts
        if not bbo_trade_only:
            ev = self._depth.publish(depth.recv_ts, depth)
            self.depth.publish(Frame(ev, ev.id.seqnum))
            if depth.trades_from_bbo:
                return None
        trade = (
            None
            if depth.trade_px is None or depth.trade_sz is None
            else Trade(depth.trade_px, depth.trade_sz)
        )
        if not bbo_trade_only:
            initial = not self._seeded
            self._seeded = True
            if trade is None or trade == self._baseline:
                return None
            self._baseline = trade
            if initial:
                return None
        if trade is None:
            return None
        row = self._trades.publish(depth.recv_ts, trade)
        frame = Frame(row, row.id.seqnum)
        self.trades.publish(frame)
        # Charge the configured upper bound including framing. A gateway failure
        # cannot stop local ingestion or synchronously invoke a DB query.
        self.replay.append(frame, self.replay.limits.max_frame_bytes)
        return frame

    def run_factor(self, frame: Frame[Trade], now: Callable[[], int]) -> bool:
        """Run on an independent consumer. Derived IDs are local, source lineage survives."""
        if frame.event.id.topic != self.trades.topic or frame.event.id.epoch != self.epoch:
            return False
        stamped = frame.forward(self._trades.latest_seqnum, valid=self._connected)
        released = self.flow.receive(stamped, now())
        return self._publish_factor(released, now)

    def repair_factor(self, link: LinkBudget, now: Callable[[], int]) -> bool:
        return self._publish_factor(self.flow.repair(self.replay, link, now()), now)

    def _publish_factor(self, released: tuple[Frame[Trade], ...], now: Callable[[], int]) -> bool:
        if not released:
            if self.flow.health is not StreamHealth.HEALTHY:
                self.factors.withdraw()
            return False

        def publish(key: EventId, value: Derived) -> None:
            if value.source != key:
                message = "derived value lost its source identity"
                raise ValueError(message)
            event: StreamEvent[Derived] = self._derived.publish(released[-1].event.ts_ns, value)
            self.factors.publish(Frame(event, event.id.seqnum))

        emitted = self.flow.commit(now(), publish)
        if not emitted:
            self.factors.withdraw()
        return emitted
