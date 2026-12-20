"""ClickHouse ReplacingMergeTree WarmStore conforming to foundation_model.WarmStore."""

import hashlib
import json
import os
import re
import urllib.parse
import urllib.request

from foundation_model import (
    EventId,
    FetchRange,
    IntervalSet,
    StreamEvent,
    SyncAck,
    TopicClient,
    TopicKey,
)

from .crypto_adaptor import MarketTick, TradeTick, normalize_wire_message

CLICKHOUSE_TABLE = "test_foundation_market_frames"
DEFAULT_CLICKHOUSE_URL = ""

CLICKHOUSE_DDL = f"""CREATE TABLE IF NOT EXISTS {CLICKHOUSE_TABLE} (
    origin String,
    exchange String,
    symbol String,
    kind String,
    epoch UInt64,
    seqnum UInt64,
    ts_ns Int64,
    ingested_ns UInt64,
    payload_json String
) ENGINE = ReplacingMergeTree(ingested_ns)
PARTITION BY (origin, epoch)
ORDER BY (origin, exchange, symbol, kind, epoch, seqnum)"""


def _encode_tick(tick: MarketTick) -> str:
    if isinstance(tick, TradeTick):
        return json.dumps(
            {
                "type": "trade",
                "exchange_code": tick.exchange_code,
                "symbol": tick.symbol,
                "event_ts_ns": tick.event_ts_ns,
                "recv_ts_ns": tick.recv_ts_ns,
                "px": tick.px,
                "qx": tick.qx,
                "side": tick.side,
                "source_id": tick.source_id,
            }
        )
    return json.dumps(
        {
            "type": "depth",
            "exchange_code": tick.exchange_code,
            "symbol": tick.symbol,
            "event_ts_ns": tick.event_ts_ns,
            "recv_ts_ns": tick.recv_ts_ns,
            "px_bid": tick.px_bid,
            "qx_bid": tick.qx_bid,
            "px_ask": tick.px_ask,
            "qx_ask": tick.qx_ask,
            "bids": [list(lvl) for lvl in tick.bids],
            "asks": [list(lvl) for lvl in tick.asks],
            "source_id": tick.source_id,
        }
    )


def _decode_tick(payload_json: str) -> MarketTick:
    parsed = json.loads(payload_json)
    return normalize_wire_message(parsed)


def _sql_literal(value: str) -> str:
    escaped = value.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


class ReplicationError(RuntimeError):
    """Inconsistent history or an unverifiable destination."""


class ClickHouseUnavailableError(RuntimeError):
    """A configured ClickHouse endpoint did not answer; refusing to buffer in RAM silently."""


class ClickHouseWarmStore:
    """Two-mode ClickHouse WarmStore (HTTP :8123 or isomorphic in-memory ReplacingMergeTree)."""

    def __init__(
        self,
        *,
        endpoint: str | None = None,
        use_http: bool = True,
        timeout_s: float = 2.0,
        table: str = CLICKHOUSE_TABLE,
        allow_memory_fallback: bool = False,
    ) -> None:
        resolved = (
            (
                endpoint
                if endpoint is not None
                else os.environ.get("CLICKHOUSE_URL", DEFAULT_CLICKHOUSE_URL)
            )
            if use_http
            else None
        )
        self._endpoint = resolved.rstrip("/") if resolved else None
        self._timeout_s = timeout_s
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", table):
            message = "invalid table identifier"
            raise ValueError(message)
        self._table = table
        self._rows: dict[tuple[int, TopicKey], dict[int, tuple[int, StreamEvent[MarketTick]]]] = {}
        self._coverage: dict[tuple[int, TopicKey], IntervalSet] = {}
        self._watermarks: dict[tuple[int, TopicKey], int] = {}
        self._http_online = self._probe_and_init_http()
        if self._endpoint is not None and not self._http_online and not allow_memory_fallback:
            message = "configured ClickHouse endpoint is unreachable"
            raise ClickHouseUnavailableError(message)
        if self._http_online:
            _ = self._http_query(
                f"CREATE TABLE IF NOT EXISTS {self._table}_reclaimed (origin String, "
                "exchange String, symbol String, kind String, epoch UInt64, seqnum UInt64) "
                "ENGINE=MergeTree ORDER BY (origin,exchange,symbol,kind,epoch)"
            )

    @property
    def backend(self) -> str:
        return "clickhouse_http" if self._http_online else "in_memory_replacing_merge_tree"

    @property
    def ddl(self) -> str:
        return CLICKHOUSE_DDL.replace(CLICKHOUSE_TABLE, self._table)

    def _http_query(self, sql: str, *, body: bytes | None = None) -> str:
        if self._endpoint is None:
            return ""
        query = urllib.parse.urlencode({"query": sql})
        url = f"{self._endpoint}/?{query}"
        req = urllib.request.Request(url, data=body, method="POST")
        with urllib.request.urlopen(req, timeout=self._timeout_s) as resp:
            data: bytes = resp.read()
            return data.decode("utf-8")

    def _probe_and_init_http(self) -> bool:
        if self._endpoint is None:
            return False
        ping_url = f"{self._endpoint}/ping"
        try:
            with urllib.request.urlopen(ping_url, timeout=self._timeout_s) as resp:
                if resp.status != 200:
                    return False
            _ = self._http_query(self.ddl)
        except OSError:
            return False
        return True

    def insert_batch(
        self,
        events: tuple[StreamEvent[MarketTick], ...] | list[StreamEvent[MarketTick]],
        *,
        ingested_ns: int = 0,
    ) -> int:
        if not events:
            return 0
        if self._http_online:
            self._insert_http(events, ingested_ns=ingested_ns)
            # Preserve the per-writer insert count without retaining a second copy of every payload.
            inserted = 0
            for event in events:
                key = (event.id.epoch, event.id.topic)
                seq = event.id.seqnum
                seen = self._coverage.setdefault(key, IntervalSet())
                if not seen.contains(seq):
                    inserted += 1
                    seen.insert(seq, seq)
            return inserted
        return self._insert_memory(events, ingested_ns=ingested_ns)

    def _insert_memory(
        self,
        events: tuple[StreamEvent[MarketTick], ...] | list[StreamEvent[MarketTick]],
        *,
        ingested_ns: int,
    ) -> int:
        inserted = 0
        for event in events:
            key = (event.id.epoch, event.id.topic)
            bucket = self._rows.setdefault(key, {})
            existing = bucket.get(event.id.seqnum)
            if existing is None:
                inserted += 1
                bucket[event.id.seqnum] = (ingested_ns, event)
            elif ingested_ns >= existing[0]:
                bucket[event.id.seqnum] = (ingested_ns, event)
            cov = self._coverage.setdefault(key, IntervalSet())
            cov.insert(event.id.seqnum, event.id.seqnum)
        return inserted

    def _insert_http(
        self,
        events: tuple[StreamEvent[MarketTick], ...] | list[StreamEvent[MarketTick]],
        *,
        ingested_ns: int,
    ) -> None:
        lines = [
            json.dumps(
                {
                    "origin": ev.id.topic.origin,
                    "exchange": ev.id.topic.exchange,
                    "symbol": ev.id.topic.symbol,
                    "kind": ev.id.topic.kind,
                    "epoch": ev.id.epoch,
                    "seqnum": ev.id.seqnum,
                    "ts_ns": ev.ts_ns,
                    "ingested_ns": ingested_ns,
                    "payload_json": _encode_tick(ev.payload),
                }
            )
            for ev in events
        ]
        sql = f"INSERT INTO {self._table} FORMAT JSONEachRow"
        body = ("\n".join(lines) + "\n").encode("utf-8")
        _ = self._http_query(sql, body=body)

    def ingest_unordered(
        self,
        client: TopicClient[MarketTick],
        events: tuple[StreamEvent[MarketTick], ...] | list[StreamEvent[MarketTick]],
        *,
        ingested_ns: int = 0,
    ) -> int:
        """Ingest events through a Policy.UNORDERED TopicClient into ReplacingMergeTree."""
        batch: list[StreamEvent[MarketTick]] = []
        for event in events:
            step = client.step(event)
            batch.extend(env.event for env in step.emitted)
        return self.insert_batch(batch, ingested_ns=ingested_ns)

    def read_range(self, request: FetchRange) -> tuple[StreamEvent[MarketTick], ...]:
        if request.end < request.start:
            return ()
        if self._http_online:
            return self._read_range_http(request)
        bucket = self._rows.get((request.epoch, request.topic))
        if bucket is None:
            return ()
        out: list[StreamEvent[MarketTick]] = []
        for seq in range(request.start, request.end + 1):
            row = bucket.get(seq)
            if row is not None:
                out.append(row[1])
        return tuple(out)

    def range_digest(self, request: FetchRange) -> tuple[str, int, int]:
        """(scheme, row count, sum of per-row hashes mod 2**64), computed where the rows live."""
        if self._http_online:
            raw = self._http_query(
                f"SELECT count(), sum(cityHash64(seqnum, ts_ns, payload_json)) FROM {self._table} "
                f"FINAL WHERE {self._topic_where(request.epoch, request.topic)} "
                f"AND seqnum BETWEEN {request.start} AND {request.end} FORMAT TabSeparated"
            )
            count, digest = raw.split()
            return "clickhouse-cityhash64-sum", int(count), int(digest)
        bucket = self._rows.get((request.epoch, request.topic), {})
        rows = [bucket[s][1] for s in range(request.start, request.end + 1) if s in bucket]
        digest = 0
        for row in rows:
            canonical = json.dumps([row.id.seqnum, row.ts_ns, _encode_tick(row.payload)])
            h = hashlib.blake2b(canonical.encode("utf-8"), digest_size=8).digest()
            digest = (digest + int.from_bytes(h, "little")) % (1 << 64)
        return "python-blake2b8-sum", len(rows), digest

    def _digests_match(self, other: "ClickHouseWarmStore", chunk: FetchRange) -> bool:
        mine = self.range_digest(chunk)
        return mine[1] == chunk.end - chunk.start + 1 and mine == other.range_digest(chunk)

    def _topic_where(self, epoch: int, topic: TopicKey) -> str:
        return (
            f"origin = {_sql_literal(topic.origin)} "
            f"AND exchange = {_sql_literal(topic.exchange)} "
            f"AND symbol = {_sql_literal(topic.symbol)} "
            f"AND kind = {_sql_literal(topic.kind)} "
            f"AND epoch = {epoch}"
        )

    def truncate(self) -> None:
        if self._http_online:
            _ = self._http_query(f"TRUNCATE TABLE IF EXISTS {self._table}")
            _ = self._http_query(f"TRUNCATE TABLE IF EXISTS {self._table}_reclaimed")
        self._watermarks.clear()
        self._rows.clear()
        self._coverage.clear()

    def _read_range_http(self, request: FetchRange) -> tuple[StreamEvent[MarketTick], ...]:
        t = request.topic
        sql = (
            f"SELECT seqnum, ts_ns, payload_json FROM {self._table} FINAL "
            f"WHERE {self._topic_where(request.epoch, t)} "
            f"AND seqnum >= {request.start} AND seqnum <= {request.end} "
            f"ORDER BY seqnum ASC FORMAT JSONEachRow"
        )
        raw = self._http_query(sql)
        out: list[StreamEvent[MarketTick]] = []
        for line in raw.splitlines():
            if not line.strip():
                continue
            row = json.loads(line)
            ev_id = EventId(request.epoch, t, int(row["seqnum"]))
            out.append(StreamEvent(ev_id, int(row["ts_ns"]), _decode_tick(row["payload_json"])))
        return tuple(out)

    def _coverage_http(self, epoch: int, topic: TopicKey) -> IntervalSet:
        sql = (
            f"SELECT seqnum FROM {self._table} FINAL "
            f"WHERE {self._topic_where(epoch, topic)} "
            f"ORDER BY seqnum ASC FORMAT JSONEachRow"
        )
        raw = self._http_query(sql)
        cov = IntervalSet()
        for line in raw.splitlines():
            if not line.strip():
                continue
            seq = int(json.loads(line)["seqnum"])
            cov.insert(seq, seq)
        return cov

    def _row_count_http(self, epoch: int, topic: TopicKey, *, max_seqnum: int | None = None) -> int:
        extra = f" AND seqnum <= {max_seqnum}" if max_seqnum is not None else ""
        sql = (
            f"SELECT count() AS cnt FROM {self._table} FINAL "
            f"WHERE {self._topic_where(epoch, topic)}{extra} "
            f"FORMAT JSONEachRow"
        )
        raw = self._http_query(sql).strip()
        if not raw:
            return 0
        return int(json.loads(raw.splitlines()[0])["cnt"])

    def latest_seqnum(self, epoch: int, topic: TopicKey) -> int:
        """Restore a writer's upper bound without reading the whole stream into memory."""
        if self._http_online:
            sql = (
                f"SELECT greatest((SELECT max(seqnum) FROM {self._table} "
                f"WHERE {self._topic_where(epoch, topic)}), "
                f"(SELECT max(seqnum) FROM {self._table}_reclaimed "
                f"WHERE {self._topic_where(epoch, topic)})) FORMAT TabSeparated"
            )
            return int(self._http_query(sql).strip() or "0")
        return max(
            self._watermarks.get((epoch, topic), 0),
            max(self._rows.get((epoch, topic), {}), default=0),
        )

    def coverage(self, epoch: int, topic: TopicKey) -> IntervalSet:
        if self._http_online:
            return self._coverage_http(epoch, topic)
        cov = self._coverage.get((epoch, topic))
        copy = IntervalSet()
        if cov is not None:
            for start, end in cov.intervals:
                copy.insert(start, end)
        return copy

    def missing_ranges(
        self, epoch: int, topic: TopicKey, start: int, end: int
    ) -> tuple[FetchRange, ...]:
        if end < start:
            return ()
        cov = self.coverage(epoch, topic)
        return tuple(
            FetchRange(epoch, topic, gap_start, gap_end)
            for gap_start, gap_end in cov.uncovered_within(start, end)
        )

    def _reclaim_memory(self, key: tuple[int, TopicKey], verified_up_to: int) -> int:
        bucket = self._rows.get(key)
        if bucket is None:
            return 0
        to_delete = [seq for seq in bucket if seq <= verified_up_to]
        for seq in to_delete:
            del bucket[seq]
        cov = self._coverage.get(key)
        if cov is not None:
            cov.remove(1, verified_up_to)
        return len(to_delete)

    def _table_id(self) -> str:
        return self._http_query(
            "SELECT toString(uuid) FROM system.tables WHERE database=currentDatabase() "
            f"AND name={_sql_literal(self._table)} FORMAT TabSeparated"
        ).strip()

    def _independent_peer(self, destination: "ClickHouseWarmStore") -> bool:
        if self is destination or self._http_online != destination._http_online:
            return False
        if self._http_online:
            left, right = self._table_id(), destination._table_id()
            unknown = {"", "00000000-0000-0000-0000-000000000000"}
            return left not in unknown and right not in unknown and left != right
        return self._endpoint is None and destination._endpoint is None

    def reconcile_from(
        self, source: "ClickHouseWarmStore", request: FetchRange, *, ingested_ns: int
    ) -> int:
        """Repair missing or different rows from an authoritative, immutable source range."""
        if not source._independent_peer(self) or request.start < 1 or request.end < request.start:
            message = "expected two distinct stores and a valid range"
            raise ReplicationError(message)
        copied = 0
        for start in range(request.start, request.end + 1, 1024):
            chunk = FetchRange(request.epoch, request.topic, start, min(request.end, start + 1023))
            if source._digests_match(self, chunk):
                continue
            rows = source.read_range(chunk)
            if len(rows) != chunk.end - start + 1:
                message = "authoritative range is incomplete"
                raise ReplicationError(message)
            existing = {row.id: row for row in self.read_range(chunk)}
            changes = [row for row in rows if existing.get(row.id) != row]
            if changes:
                _ = self.insert_batch(changes, ingested_ns=ingested_ns)
                if self.read_range(chunk) != rows:
                    message = "destination did not retain the authoritative version"
                    raise ReplicationError(message)
            copied += len(changes)
        return copied

    def reclaim_after_verification(
        self, ack: SyncAck, *, destination: "ClickHouseWarmStore"
    ) -> int:
        """Verify every destination chunk (digest, else row by row) before deletion."""
        if ack.verified_up_to <= 0 or not self._independent_peer(destination):
            return 0
        for start in range(1, ack.verified_up_to + 1, 1024):
            chunk = FetchRange(ack.epoch, ack.topic, start, min(ack.verified_up_to, start + 1023))
            if self._digests_match(destination, chunk):
                continue
            received = destination.read_range(chunk)
            if len(received) != chunk.end - start + 1:
                return 0
            if any(row != received[row.id.seqnum - start] for row in self.read_range(chunk)):
                return 0
        return self._drop_prefix(ack)

    def reclaim_verified(
        self, ack: SyncAck, *, destination: "ClickHouseWarmStore | None" = None
    ) -> int:
        """A bare ACK carries no evidence and cannot authorize deletion."""
        if destination is None:
            return 0
        return self.reclaim_after_verification(ack, destination=destination)

    def _drop_prefix(self, ack: SyncAck) -> int:
        if ack.verified_up_to <= 0:
            return 0
        key = (ack.epoch, ack.topic)
        if not self._http_online:
            self._watermarks[key] = max(
                self._watermarks.get(key, 0), min(self.latest_seqnum(*key), ack.verified_up_to)
            )
            return self._reclaim_memory(key, ack.verified_up_to)
        deleted = self._row_count_http(ack.epoch, ack.topic, max_seqnum=ack.verified_up_to)
        if deleted > 0:
            # Persist the writer cursor first. A crash can leave redundant rows, never a reused ID.
            _ = self._http_query(
                f"INSERT INTO {self._table}_reclaimed SELECT origin,exchange,symbol,"
                f"kind,epoch,max(seqnum) FROM {self._table} "
                f"WHERE {self._topic_where(ack.epoch, ack.topic)} "
                f"AND seqnum <= {ack.verified_up_to} "
                "GROUP BY origin,exchange,symbol,kind,epoch"
            )
            sql = (
                f"ALTER TABLE {self._table} DELETE "
                f"WHERE {self._topic_where(ack.epoch, ack.topic)} "
                f"AND seqnum <= {ack.verified_up_to} SETTINGS mutations_sync = 1"
            )
            _ = self._http_query(sql)
            if key in self._coverage:
                self._coverage[key].remove(1, ack.verified_up_to)
        return deleted

    def row_count(self, epoch: int, topic: TopicKey) -> int:
        if self._http_online:
            return self._row_count_http(epoch, topic)
        bucket = self._rows.get((epoch, topic))
        return len(bucket) if bucket is not None else 0
