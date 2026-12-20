"""Crypto market data adaptor normalizing live Binance perps & aggregator wire frames."""

import json
import os
from dataclasses import dataclass
from pathlib import Path

from foundation_model import NetServerNode, StreamEvent, TopicKey, WarmStore

SYNTHETIC_CAPTURE = Path(__file__).resolve().parent / "data" / "btc_perps_synthetic.jsonl"
DEFAULT_CAPTURE_PATH = Path(os.environ.get("STREAMFRONT_CAPTURE", str(SYNTHETIC_CAPTURE)))


class UnsupportedWireMessageError(ValueError):
    def __init__(self, msg_type: object) -> None:
        super().__init__(f"unsupported wire message type: {msg_type!r}")


class InvalidFieldTypeError(TypeError):
    def __init__(self, field: str, actual: object) -> None:
        super().__init__(f"invalid value for field {field!r}: {actual!r}")


@dataclass(frozen=True, slots=True)
class TradeTick:
    exchange_code: str
    symbol: str
    event_ts_ns: int
    recv_ts_ns: int
    px: float
    qx: float
    side: str
    source_id: int = 0


@dataclass(frozen=True, slots=True)
class DepthSnapshot:
    exchange_code: str
    symbol: str
    event_ts_ns: int
    recv_ts_ns: int
    px_bid: float
    qx_bid: float
    px_ask: float
    qx_ask: float
    bids: tuple[tuple[float, float], ...]
    asks: tuple[tuple[float, float], ...]
    source_id: int = 0


type MarketTick = DepthSnapshot | TradeTick


def _as_str(raw: dict[str, object], key: str) -> str:
    val = raw.get(key)
    if not isinstance(val, str):
        raise InvalidFieldTypeError(key, val)
    return val


def _as_float(raw: dict[str, object], key: str) -> float:
    val = raw.get(key)
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        raise InvalidFieldTypeError(key, val)
    return float(val)


def _as_opt_int(raw: dict[str, object], key: str, *, default: int = 0) -> int:
    val = raw.get(key, default)
    if isinstance(val, bool) or not isinstance(val, int):
        raise InvalidFieldTypeError(key, val)
    return val


def _extract_ts_ns(raw: dict[str, object], ns_key: str, ms_key: str) -> int:
    ns_val = raw.get(ns_key)
    if isinstance(ns_val, int) and not isinstance(ns_val, bool):
        return ns_val
    ms_val = raw.get(ms_key)
    if isinstance(ms_val, int) and not isinstance(ms_val, bool):
        return ms_val * 1_000_000
    raise InvalidFieldTypeError(ns_key, ns_val)


def _parse_levels(
    raw_levels: object,
    top_px: float,
    top_qx: float,
) -> tuple[tuple[float, float], ...]:
    if not isinstance(raw_levels, list) or not raw_levels:
        return ((top_px, top_qx),)
    parsed = [
        (float(entry[0]), float(entry[1]))
        for entry in raw_levels
        if isinstance(entry, (list, tuple))
        and len(entry) >= 2
        and isinstance(entry[0], (int, float))
        and isinstance(entry[1], (int, float))
    ]
    return tuple(parsed) if parsed else ((top_px, top_qx),)


def _normalize_trade(raw: dict[str, object]) -> TradeTick:
    return TradeTick(
        exchange_code=_as_str(raw, "exchange_code"),
        symbol=_as_str(raw, "symbol"),
        event_ts_ns=_extract_ts_ns(raw, "event_ts_ns", "event_ts"),
        recv_ts_ns=_extract_ts_ns(raw, "recv_ts_ns", "recv_ts"),
        px=_as_float(raw, "px"),
        qx=_as_float(raw, "qx"),
        side=_as_str(raw, "side"),
        source_id=_as_opt_int(raw, "source_id", default=0),
    )


def _normalize_depth(raw: dict[str, object]) -> DepthSnapshot:
    px_bid = _as_float(raw, "px_bid")
    qx_bid = _as_float(raw, "qx_bid")
    px_ask = _as_float(raw, "px_ask")
    qx_ask = _as_float(raw, "qx_ask")
    bids = _parse_levels(raw.get("bids"), px_bid, qx_bid)
    asks = _parse_levels(raw.get("asks"), px_ask, qx_ask)
    return DepthSnapshot(
        exchange_code=_as_str(raw, "exchange_code"),
        symbol=_as_str(raw, "symbol"),
        event_ts_ns=_extract_ts_ns(raw, "event_ts_ns", "event_ts"),
        recv_ts_ns=_extract_ts_ns(raw, "recv_ts_ns", "recv_ts"),
        px_bid=px_bid,
        qx_bid=qx_bid,
        px_ask=px_ask,
        qx_ask=qx_ask,
        bids=bids,
        asks=asks,
        source_id=_as_opt_int(raw, "source_id", default=0),
    )


def normalize_wire_message(raw: dict[str, object]) -> MarketTick:
    """Normalize live capture JSONL or crypto_market_aggregator JSON into MarketTick."""
    msg_type = raw.get("type")
    if msg_type == "trade":
        return _normalize_trade(raw)
    if msg_type in ("depth", "depth1"):
        return _normalize_depth(raw)
    raise UnsupportedWireMessageError(msg_type)


def load_live_capture(path: Path = DEFAULT_CAPTURE_PATH) -> tuple[MarketTick, ...]:
    """Load and normalize all ticks from a JSONL capture file."""
    ticks: list[MarketTick] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        parsed = json.loads(stripped)
        if not isinstance(parsed, dict):
            raise InvalidFieldTypeError("record", parsed)
        ticks.append(normalize_wire_message(parsed))
    return tuple(ticks)


def topic_for_tick(tick: MarketTick, *, origin: str = "SGP") -> TopicKey:
    """Derive canonical TopicKey for a MarketTick."""
    kind = "DEPTH" if isinstance(tick, DepthSnapshot) else "TRADE"
    return TopicKey(origin, tick.exchange_code, tick.symbol, kind)


class CryptoFeedPublisher:
    """Publishes normalized crypto MarketTicks into a foundation_model NetServerNode."""

    def __init__(
        self,
        server: NetServerNode[MarketTick],
        *,
        origin: str = "SGP",
        warm_store: WarmStore[MarketTick] | None = None,
    ) -> None:
        self._server = server
        self._origin = origin
        self._warm_store = warm_store
        self._registered: set[TopicKey] = set()

    @property
    def server(self) -> NetServerNode[MarketTick]:
        return self._server

    def ensure_topic(self, topic: TopicKey) -> None:
        if topic not in self._registered:
            _ = self._server.register(topic, warm_store=self._warm_store)
            self._registered.add(topic)

    def publish_tick(self, tick: MarketTick) -> StreamEvent[MarketTick]:
        topic = topic_for_tick(tick, origin=self._origin)
        self.ensure_topic(topic)
        return self._server.publish(topic, tick.event_ts_ns, tick)

    def publish_batch(
        self, ticks: tuple[MarketTick, ...] | list[MarketTick]
    ) -> tuple[StreamEvent[MarketTick], ...]:
        return tuple(self.publish_tick(tick) for tick in ticks)
