"""Verify contents before reclaim, using memory or two isolated test endpoints."""

import os
from dataclasses import replace
from uuid import uuid4

import pytest

from foundation_model import FetchRange, ServerNode, SyncAck

from .clickhouse_store import ClickHouseWarmStore, ReplicationError
from .crypto_adaptor import DepthSnapshot, MarketTick, load_live_capture, topic_for_tick


def _pair() -> tuple[ClickHouseWarmStore, ClickHouseWarmStore]:
    peer = os.environ.get("STREAMFRONT_TEST_PEER")
    if not peer:
        return ClickHouseWarmStore(use_http=False), ClickHouseWarmStore(use_http=False)
    table = f"test_streamfront_{uuid4().hex}"
    a = ClickHouseWarmStore(endpoint=os.environ["CLICKHOUSE_URL"], table=table)
    b = ClickHouseWarmStore(endpoint=peer, table=table)
    assert a.backend == b.backend == "clickhouse_http"
    return a, b


def test_verify_missing_conflicting_and_identical_rows_before_reclaim() -> None:
    source, destination = _pair()
    depths = [t for t in load_live_capture() if isinstance(t, DepthSnapshot)]
    topic = topic_for_tick(depths[0])
    origin = ServerNode[MarketTick](1, topic)
    rows = tuple(origin.publish(t.event_ts_ns, t) for t in depths[:12])
    _ = source.insert_batch(rows, ingested_ns=1)
    _ = destination.insert_batch(rows[4:], ingested_ns=1)
    req = FetchRange(1, topic, 1, 12)
    ack = SyncAck(1, topic, 12, 1_000)
    assert source.reclaim_after_verification(ack, destination=destination) == 0
    assert source.reclaim_after_verification(ack, destination=source) == 0
    assert source.row_count(1, topic) == 12
    assert destination.reconcile_from(source, req, ingested_ns=2) == 4
    changed = replace(rows[1], payload=rows[0].payload)
    _ = destination.insert_batch((changed,), ingested_ns=10)
    assert not destination.missing_ranges(1, topic, 1, 12)
    assert source.reclaim_after_verification(ack, destination=destination) == 0
    with pytest.raises(ReplicationError, match="authoritative version"):
        _ = destination.reconcile_from(source, req, ingested_ns=3)
    assert source.read_range(req) == rows
    assert destination.reconcile_from(source, req, ingested_ns=11) == 1
    assert destination.reconcile_from(source, req, ingested_ns=12) == 0
    assert source.reclaim_after_verification(ack, destination=destination) == 12
    assert source.row_count(1, topic) == 0
    assert ServerNode[MarketTick](1, topic, warm_store=source).latest_seqnum == 12
    assert destination.read_range(req) == rows


def test_cold_fetch_and_sequence_resume_in_same_epoch() -> None:
    store, _ = _pair()
    depths = [t for t in load_live_capture() if isinstance(t, DepthSnapshot)]
    topic = topic_for_tick(depths[0])
    origin = ServerNode[MarketTick](1, topic)
    rows = tuple(origin.publish(t.event_ts_ns, t) for t in depths)
    _ = store.insert_batch(rows)
    restarted = ServerNode[MarketTick](1, topic, warm_store=store)
    assert restarted.latest_seqnum == len(rows)
    assert restarted.fetch(FetchRange(1, topic, 1, len(rows))).events == rows
    assert restarted.publish(rows[-1].ts_ns + 1, depths[-1]).id.seqnum == len(rows) + 1
    assert ServerNode[MarketTick](2, topic, warm_store=store).latest_seqnum == 0


@pytest.mark.skipif(not os.environ.get("STREAMFRONT_TEST_PEER"), reason="two HTTP stores required")
def test_http_alias_rejected_and_reclaimed_cursor_survives_new_reader() -> None:
    table = f"resume_{uuid4().hex}"
    url = os.environ["CLICKHOUSE_URL"]
    source = ClickHouseWarmStore(endpoint=url, table=table)
    alias = ClickHouseWarmStore(endpoint=url.replace("127.0.0.1", "localhost"), table=table)
    dest = ClickHouseWarmStore(endpoint=os.environ["STREAMFRONT_TEST_PEER"], table=table)
    assert source.backend == alias.backend == dest.backend == "clickhouse_http"
    tick = load_live_capture()[0]
    topic = topic_for_tick(tick)
    server = ServerNode[MarketTick](1, topic)
    rows = (server.publish(tick.event_ts_ns, tick),)
    _ = source.insert_batch(rows)
    _ = dest.insert_batch(rows)
    ack = SyncAck(1, topic, 1, 100)
    assert source.reclaim_verified(ack, destination=alias) == 0
    assert source.reclaim_verified(ack, destination=dest) == 1
    cold = ClickHouseWarmStore(endpoint=url, table=table)
    assert cold.row_count(1, topic) == 0
    resumed = ServerNode[MarketTick](1, topic, warm_store=cold)
    assert resumed.publish(tick.event_ts_ns + 1, tick).id.seqnum == 2
