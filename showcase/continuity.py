"""Check exchange continuity before allocating a collector EventId."""

import json
import math
from dataclasses import replace
from pathlib import Path

from foundation_model import StreamEvent, StreamHealth

from .crypto_adaptor import (
    CryptoFeedPublisher,
    MarketTick,
    TradeTick,
    load_live_capture,
    normalize_wire_message,
)


class SourceGap(ValueError):
    """The source requires a new, independently verified anchor."""


class ContinuousTrades:
    """One positive, consecutive numeric source ID space per subscription."""

    def __init__(
        self, publisher: CryptoFeedPublisher, exchange: str, symbol: str, next_id: int
    ) -> None:
        if next_id <= 0:
            message = "a trusted positive source anchor is required"
            raise ValueError(message)
        self._publisher = publisher
        self._stream = (exchange, symbol)
        self.next_id = next_id
        self.health = StreamHealth.SYNCING
        self._last: TradeTick | None = None

    def receive(self, raw: dict[str, object]) -> StreamEvent[MarketTick] | None:
        if self.health is StreamHealth.FAULTED:
            message = "source remains quarantined until resynchronized"
            raise SourceGap(message)
        self.health = StreamHealth.FAULTED
        if raw.get("type") != "trade":
            message = "unexpected frame or upstream loss notification"
            raise SourceGap(message)
        tick = normalize_wire_message(raw)
        if not isinstance(tick, TradeTick) or (tick.exchange_code, tick.symbol) != self._stream:
            message = "wrong source stream"
            raise SourceGap(message)
        if self._last is not None and replace(tick, recv_ts_ns=self._last.recv_ts_ns) == self._last:
            self.health = StreamHealth.HEALTHY
            return None
        if (
            tick.source_id != self.next_id
            or tick.side not in ("buy", "sell")
            or not all(math.isfinite(v) and v > 0 for v in (tick.px, tick.qx))
            or tick.event_ts_ns <= 0
            or (self._last and tick.event_ts_ns < self._last.event_ts_ns)
        ):
            message = f"expected valid trade {self.next_id}, received {tick.source_id}"
            raise SourceGap(message)
        event = self._publisher.publish_tick(tick)
        self._last = tick
        self.next_id += 1
        self.health = StreamHealth.HEALTHY
        return event


def repair_binance_capture(
    capture: Path, reference: Path, *, start: int, end: int, received_ns: int
) -> tuple[tuple[TradeTick, ...], tuple[int, ...]]:
    """Rebuild a closed aggregate-trade range from the archived exchange response."""
    if start <= 0 or end < start or received_ns <= 0:
        message = "invalid source bounds or recovery timestamp"
        raise SourceGap(message)
    records = json.loads(reference.read_text())
    if [row["a"] for row in records] != list(range(start, end + 1)):
        message = "exchange response does not cover requested interval exactly"
        raise SourceGap(message)
    trades = [t for t in load_live_capture(capture) if isinstance(t, TradeTick)]
    observed = {t.source_id: t for t in trades}
    if len(trades) != len(observed) or not observed or min(observed) < start or max(observed) > end:
        message = "duplicate, absent or unrelated captured IDs"
        raise SourceGap(message)
    complete: list[TradeTick] = []
    missing: list[int] = []
    for row in records:
        key = row["a"]
        expected = TradeTick(
            "BINANCE",
            "BTC/USDT:USDT",
            row["T"] * 1_000_000,
            received_ns,
            float(row["p"]),
            float(row["q"]),
            "sell" if row["m"] else "buy",
            key,
        )
        if (
            type(key) is not int
            or type(row["m"]) is not bool
            or type(row["T"]) is not int
            or not all(math.isfinite(v) and v > 0 for v in (expected.px, expected.qx))
            or expected.event_ts_ns <= 0
            or (complete and complete[-1].event_ts_ns > expected.event_ts_ns)
        ):
            message = f"invalid authoritative record at {key}"
            raise SourceGap(message)
        old = observed.get(key)
        if old is None:
            missing.append(key)
        elif replace(old, recv_ts_ns=received_ns) != expected:
            message = f"captured content conflicts with exchange at {key}"
            raise SourceGap(message)
        complete.append(old or expected)
    return tuple(complete), tuple(missing)
