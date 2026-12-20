"""Synthetic and recorded BTC perpetual examples with a ClickHouse warm store."""

from typing import TYPE_CHECKING

from .clickhouse_store import CLICKHOUSE_DDL, CLICKHOUSE_TABLE, ClickHouseWarmStore
from .crypto_adaptor import (
    DEFAULT_CAPTURE_PATH,
    CryptoFeedPublisher,
    DepthSnapshot,
    InvalidFieldTypeError,
    MarketTick,
    TradeTick,
    UnsupportedWireMessageError,
    load_live_capture,
    normalize_wire_message,
    topic_for_tick,
)
from .quant_mm import (
    InvalidMMConfigError,
    MicrostructureMMEngine,
    MMConfig,
    QuoteDecision,
    QuoteSnapshot,
    QuoteStatus,
    compute_avellaneda_stoikov,
    compute_microprice,
    compute_obi5,
)

if TYPE_CHECKING:
    from .evaluate_scorecard import DEFAULT_SCORECARD_PATH, run_all_scorecards


def __getattr__(name: str) -> object:
    if name in ("DEFAULT_SCORECARD_PATH", "run_all_scorecards"):
        from . import evaluate_scorecard

        return getattr(evaluate_scorecard, name)
    raise AttributeError(name)


__all__ = [
    "CLICKHOUSE_DDL",
    "CLICKHOUSE_TABLE",
    "DEFAULT_CAPTURE_PATH",
    "DEFAULT_SCORECARD_PATH",
    "ClickHouseWarmStore",
    "CryptoFeedPublisher",
    "DepthSnapshot",
    "InvalidFieldTypeError",
    "InvalidMMConfigError",
    "MMConfig",
    "MarketTick",
    "MicrostructureMMEngine",
    "QuoteDecision",
    "QuoteSnapshot",
    "QuoteStatus",
    "TradeTick",
    "UnsupportedWireMessageError",
    "compute_avellaneda_stoikov",
    "compute_microprice",
    "compute_obi5",
    "load_live_capture",
    "normalize_wire_message",
    "run_all_scorecards",
    "topic_for_tick",
]
