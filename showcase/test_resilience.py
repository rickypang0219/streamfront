"""Source identity, clock boundaries, link failures and process crash recovery."""

import json
import subprocess
import sys
from pathlib import Path

import pytest

from foundation_model import AgeBudget, EventId, NetServerNode, StreamHealth

from .checkpoint import Checkpoints, Snapshot, StaleWriter
from .continuity import ContinuousTrades, SourceGap, repair_binance_capture
from .crypto_adaptor import CryptoFeedPublisher, MarketTick
from .network_lab import TOPIC, TOTAL, measure_links


def _trade(seq: int) -> dict[str, object]:
    return dict(
        type="trade",
        symbol="BTC/USDT:USDT",
        exchange_code="BINANCE",
        source_id=seq,
        px=1.25,
        qx=2.0,
        side="buy",
        event_ts=1,
        recv_ts=2,
    )


def _feed() -> ContinuousTrades:
    return ContinuousTrades(
        CryptoFeedPublisher(NetServerNode[MarketTick](1)), "BINANCE", "BTC/USDT:USDT", 41
    )


def test_identical_prints_use_source_identity_not_price_time_volume() -> None:
    feed = _feed()
    a = feed.receive(_trade(41))
    assert feed.receive(dict(_trade(41), recv_ts=5)) is None
    b = feed.receive(_trade(42))
    assert a and b and (a.id.seqnum, b.id.seqnum) == (1, 2)


@pytest.mark.parametrize(
    "wrong",
    [
        _trade(43),
        _trade(0),
        dict(_trade(41), px=3.0),
        dict(_trade(42), symbol="ETH"),
        {"type": "gap"},
    ],
)
def test_source_loss_is_latched_before_resequencing(wrong: dict[str, object]) -> None:
    feed = _feed()
    _ = feed.receive(_trade(41))
    with pytest.raises(SourceGap):
        _ = feed.receive(wrong)
    with pytest.raises(SourceGap):
        _ = feed.receive(_trade(42))
    assert feed.health is StreamHealth.FAULTED and feed.next_id == 42


def test_backfill_rejects_missing_and_conflicting_authority(tmp_path: Path) -> None:
    raw = tmp_path / "input"
    raw.write_text(json.dumps(_trade(41)) + "\n" + json.dumps(_trade(43)))
    archive = tmp_path / "archive"
    rows = [dict(a=n, T=1, p="1.25", q="2.0", m=False) for n in range(41, 44)]
    archive.write_text(json.dumps(rows))
    restored, missing = repair_binance_capture(raw, archive, start=41, end=43, received_ns=5000000)
    assert missing == (42,) and [t.source_id for t in restored] == [41, 42, 43]
    assert [t.recv_ts_ns for t in restored] == [2000000, 5000000, 2000000]
    for corrupt in (rows[:-1], list(reversed(rows)), [dict(rows[0], p="4"), *rows[1:]]):
        archive.write_text(json.dumps(corrupt))
        with pytest.raises(SourceGap):
            _ = repair_binance_capture(raw, archive, start=41, end=43, received_ns=5000000)


def test_network_limits_are_visible() -> None:
    rows = measure_links()
    assert rows["long_rtt_small_window"]["drain_ms"] is None
    assert rows["long_rtt"]["cursor"] == TOTAL
    assert rows["saturated"]["lag_at_stop"] != 0
    assert rows["satellite_jitter"]["dropped_frames"] != 0
    assert rows["lost_subscription"]["reconnects"] != 0
    assert rows["partition"]["reconnects"] != 0
    assert rows["local"]["decisions"] != 0
    assert rows["permanent_partition"]["longest_silence_ms"] == 24000
    assert rows["expired_history"]["last_signal_ms"] == rows["partition"]["last_signal_ms"]


def test_age_at_sink_includes_clock_uncertainty_and_silence() -> None:
    age = AgeBudget(100, 10)
    tick = EventId(1, TOPIC, 107)
    assert age.current(tick, tick, 100, 110) and age.current(tick, tick, 100, 190)
    assert not age.current(tick, tick, 100, 109) and not age.current(tick, tick, 100, 191)
    assert not age.current(tick, None, 100, 150)
    assert not age.current(tick, EventId(1, TOPIC, 108), 100, 150)


@pytest.mark.parametrize("phase", ["uncommitted", "committed"])
def test_process_exit_preserves_atomic_snapshot_and_signal(tmp_path: Path, phase: str) -> None:
    path = tmp_path / "state.db"
    initial = Snapshot(EventId(1, TOPIC, 0), b"0")
    prior = Snapshot(EventId(1, TOPIC, 102), b"5253")
    final = Snapshot(EventId(1, TOPIC, 107), b"5778")
    store = Checkpoints(path)
    with store.stage(initial, prior):
        pass
    store.close()
    child = """
import os,sys
from pathlib import Path
from showcase.checkpoint import Checkpoints,Snapshot
from showcase.network_lab import TOPIC
from foundation_model import EventId
db=Checkpoints(Path(sys.argv[1]))
s=db.restore(Snapshot(EventId(1,TOPIC,0),b'0'))
next_state=int(s.state)+sum(range(s.cursor.seqnum+1,108))
latest=Snapshot(EventId(1,TOPIC,107),str(next_state).encode())
with db.stage(s,latest,decision=b'107',current_head=latest.cursor):
    if sys.argv[2]=='uncommitted':
        os._exit(81)
os._exit(82)
"""
    result = subprocess.run([sys.executable, "-c", child, str(path), phase], check=False)
    assert result.returncode == (81 if phase == "uncommitted" else 82)
    reader = Checkpoints(path)
    if phase == "uncommitted":
        assert reader.restore(initial) == prior and reader.decision_at(final.cursor) is None
        with reader.stage(prior, final, decision=b"107", current_head=final.cursor):
            pass
    assert reader.restore(initial) == final
    assert reader.decision_at(final.cursor) == b"107"
    with pytest.raises(StaleWriter), reader.stage(prior, final):
        pass
    with (
        pytest.raises(StaleWriter),
        reader.stage(
            final,
            Snapshot(EventId(1, TOPIC, 108), b"x"),
            decision=b"108",
            current_head=EventId(1, TOPIC, 109),
        ),
    ):
        pass
    assert reader.restore(initial) == final
    reader.close()
