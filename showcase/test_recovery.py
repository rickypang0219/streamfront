"""End-to-end MM checks with synthetic or privately supplied BTC depth snapshots."""

from dataclasses import replace
from unittest.mock import patch

import pytest

from foundation_model import (
    EmissionMode,
    Envelope,
    EventId,
    StreamEvent,
    StreamHealth,
)

from .crypto_adaptor import DepthSnapshot, MarketTick, load_live_capture, topic_for_tick
from .quant_mm import MicrostructureMMEngine, QuoteStatus, compute_avellaneda_stoikov
from .recovery import measure, run_case


def _books() -> list[DepthSnapshot]:
    return [t for t in load_live_capture() if isinstance(t, DepthSnapshot)][30:39]


def test_sc121_counts_real_callbacks_and_compares_all_six_factors() -> None:
    runs = measure()
    assert runs["requested"].cursor_before_repair == 102
    assert runs["requested"].buffered == 3
    assert runs["requested"].requests == [(103, 104)]
    assert runs["gap_at_106"].requests == [(103, 104), (106, 106)]
    assert runs["newer_heartbeat"].requests == [(103, 104), (108, 109)]
    for case, result in runs.items():
        head = {"later_live": 108, "newer_heartbeat": 109}.get(case, 107)
        assert result.updates == list(range(103, head + 1))
        assert result.evaluations == result.active == ([] if case == "stale_input" else [head])
        assert result.duplicate_rows == 0
        assert result.matches_clean
    assert runs["requested"].factors == runs["duplicates"].factors
    assert runs["stale_input"].sigma == runs["requested"].sigma
    assert runs["stale_input"].factors is None


def test_repair_prices_the_tail_once_including_a_nonzero_inventory() -> None:
    with patch(
        "showcase.quant_mm.compute_avellaneda_stoikov", wraps=compute_avellaneda_stoikov
    ) as price:
        result = run_case(_books(), (105, 106, 107))
        # Two healthy events, one recovered event and an independent clean control.
        assert price.call_count == 4
        assert result.evaluations == [107]
        assert result.factors is not None
        assert result.factors[3] != result.factors[1]


def test_legacy_observation_and_health_never_price_an_old_book() -> None:
    engine = MicrostructureMMEngine()
    book = _books()[0]
    topic = topic_for_tick(book)
    for n in range(1, 6):
        event: StreamEvent[MarketTick] = StreamEvent(EventId(1, topic, n), n * 100, book)
        mode = EmissionMode.REPLAY_FRONTIER if n == 5 else EmissionMode.REPLAY_HISTORICAL
        row = engine.on_envelope(Envelope(event, mode), StreamHealth.HEALTHY)
        assert (row.status is QuoteStatus.ACTIVE) == (n == 5)
    assert engine.evaluation_count == 1
    assert engine.update_count == 5
    for health in (StreamHealth.OFFLINE, StreamHealth.SYNCING, StreamHealth.HEALTHY):
        assert engine.on_health_change(600, health).status is QuoteStatus.PULLED
    assert engine.evaluation_count == 1


@pytest.mark.parametrize("bad_px", [float("nan"), float("inf"), -1.0, 90_000.0])
def test_invalid_book_never_calls_pricing(bad_px: float) -> None:
    book = _books()[0]
    broken = replace(book, px_bid=bad_px, bids=((bad_px, book.qx_bid),))
    ev: StreamEvent[MarketTick] = StreamEvent(EventId(1, topic_for_tick(book), 1), 1, broken)
    engine = MicrostructureMMEngine()
    quote = engine.on_envelope(Envelope(ev, EmissionMode.LIVE), StreamHealth.HEALTHY)
    assert quote.status is QuoteStatus.PULLED
    assert engine.evaluation_count == 0
