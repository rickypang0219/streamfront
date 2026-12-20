"""Check the real strategy callbacks during loss, reordering, disconnects and replay."""

import json
import logging
import sys
from collections import Counter
from dataclasses import replace

from foundation_model import (
    EmissionMode,
    Envelope,
    EventId,
    NodeStep,
    ProdNetNode,
    SignalProcessor,
    StreamEvent,
    StreamHealth,
)

from .crypto_adaptor import DepthSnapshot, MarketTick, load_live_capture, topic_for_tick
from .evaluate_scorecard import LOSSY_NETWORK, _run_single_btc_chaos_seed
from .quant_mm import MicrostructureMMEngine, QuoteDecision
from .recovery import MeasuredEngine

LOG = logging.getLogger(__name__)
type Books = tuple[DepthSnapshot, ...]


def _control(books: Books) -> dict[EventId, QuoteDecision]:
    quotes: dict[EventId, QuoteDecision] = {}
    model = MicrostructureMMEngine(initial_inventory=0.25)
    for n, book in enumerate(books, 1):
        key = EventId(1, topic_for_tick(book), n)
        event: StreamEvent[MarketTick] = StreamEvent(key, book.event_ts_ns, book)
        envelope = Envelope(event, EmissionMode.LIVE)
        assert model.update_state(envelope)
        quotes[key] = model.evaluate_signal(envelope)
    return quotes


def _trial(seed: int, books: Books, expected: dict[EventId, QuoteDecision]) -> Counter[str]:
    stats: Counter[str] = Counter()
    model = MeasuredEngine()
    processor: SignalProcessor[MarketTick, QuoteDecision] = SignalProcessor(model)
    chosen: list[int] = []

    def observe(step: NodeStep[MarketTick], node: ProdNetNode[MarketTick]) -> None:
        before = model.evaluation_count
        outputs = step.emitted
        ready = bool(outputs) and step.health is StreamHealth.HEALTHY
        # Force some complete heads to expire, independently of their recovery mode.
        fresh = (node.last_seq + seed) % 13 != 0
        actual = processor.on_step(step, node, fresh=fresh)
        assert model.evaluation_count - before == int(ready and fresh), seed
        assert (actual is not None) == (ready and fresh), seed
        stats["multi_row_batches"] += int(len(outputs) > 1)
        stats["stale_heads_suppressed"] += int(ready and not fresh)
        if actual is not None:
            assert actual.as_of == outputs[-1].event.id == node.current_head, seed
            assert actual.mode == outputs[-1].mode, seed
            assert replace(actual, mode=EmissionMode.LIVE) == expected[actual.as_of], seed
            chosen.append(actual.seqnum)
        if outputs:
            assert processor.on_step(step, node, fresh=True) is None, seed
            assert model.evaluation_count - before == int(ready and fresh), seed
            stats["duplicate_batches_ignored"] += 1

    ok, node, output = _run_single_btc_chaos_seed(
        seed, books, LOSSY_NETWORK, pre_connect=True, observe=observe
    )
    assert ok, (seed, node.last_seq, node.health)
    assert tuple(e.event.payload for e in output) == books, seed
    assert model.updates == list(range(1, len(books) + 1)), seed
    assert model.evaluations == chosen == sorted(set(chosen)), seed
    assert not model.decisions, seed
    stats["streams"] = 1
    stats["updates"] = len(model.updates)
    stats["evaluations_matching_uninterrupted"] = len(chosen)
    return stats


def verify_faults(seeds: int = 1_000) -> dict[str, int]:
    """Run deterministic streams. Compare every evaluated head with a clean control."""
    if not __debug__:
        message = "run without -O so all acceptance assertions execute"
        raise RuntimeError(message)
    books = tuple(t for t in load_live_capture() if isinstance(t, DepthSnapshot))
    if not books or seeds < 1:
        message = "at least one book and one seed are required"
        raise ValueError(message)
    expected = _control(books)
    totals: Counter[str] = Counter()
    for seed in range(1, seeds + 1):
        totals.update(_trial(seed, books, expected))
    return dict(totals)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stdout)
    LOG.info("%s", json.dumps(verify_faults(), indent=2))
