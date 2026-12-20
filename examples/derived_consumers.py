"""External derived consumers: ClickHouse WarmStore, regional relay, and bi-leg factor."""

from collections import deque
from dataclasses import dataclass
from statistics import mean, pstdev

from foundation_model import (
    EmissionMode,
    Envelope,
    FetchRange,
    FetchReplyMsg,
    FetchRpcReq,
    IntervalSet,
    NetServerNode,
    NetTopicMux,
    Policy,
    StreamEvent,
    StreamHealth,
    SyncAck,
    TopicClient,
    TopicKey,
    WireMsg,
)


class InvalidWindowSizeError(ValueError):
    def __init__(self, size: int) -> None:
        super().__init__(f"window size must be positive, got {size}")


class MockClickHouseWarmStore[P]:
    """Models ReplacingMergeTree(source_ref=epoch, row_num=seqnum) deduplicated storage."""

    def __init__(self) -> None:
        self._rows: dict[tuple[int, TopicKey], dict[int, StreamEvent[P]]] = {}
        self._coverage: dict[tuple[int, TopicKey], IntervalSet] = {}

    def insert_batch(self, events: tuple[StreamEvent[P], ...] | list[StreamEvent[P]]) -> int:
        inserted = 0
        for event in events:
            key = (event.id.epoch, event.id.topic)
            bucket = self._rows.setdefault(key, {})
            if event.id.seqnum not in bucket:
                inserted += 1
            bucket[event.id.seqnum] = event
            cov = self._coverage.setdefault(key, IntervalSet())
            cov.insert(event.id.seqnum, event.id.seqnum)
        return inserted

    def flush_from_unordered(self, client: TopicClient[P], events: list[StreamEvent[P]]) -> int:
        batch: list[StreamEvent[P]] = []
        for event in events:
            step = client.step(event)
            batch.extend(env.event for env in step.emitted)
        return self.insert_batch(batch)

    def read_range(self, request: FetchRange) -> tuple[StreamEvent[P], ...]:
        bucket = self._rows.get((request.epoch, request.topic))
        if bucket is None or request.end < request.start:
            return ()
        out: list[StreamEvent[P]] = []
        for seq in range(request.start, request.end + 1):
            ev = bucket.get(seq)
            if ev is not None:
                out.append(ev)
        return tuple(out)

    def coverage(self, epoch: int, topic: TopicKey) -> IntervalSet:
        cov = self._coverage.get((epoch, topic))
        if cov is None:
            return IntervalSet()
        copy = IntervalSet()
        for start, end in cov.intervals:
            copy.insert(start, end)
        return copy

    def reclaim_verified(self, ack: SyncAck) -> int:
        key = (ack.epoch, ack.topic)
        bucket = self._rows.get(key)
        if bucket is None or ack.verified_up_to <= 0:
            return 0
        to_delete = [seq for seq in bucket if seq <= ack.verified_up_to]
        for seq in to_delete:
            del bucket[seq]
        cov = self._coverage.get(key)
        if cov is not None:
            cov.remove(1, ack.verified_up_to)
        return len(to_delete)

    def compute_eod_missing_ranges(
        self, epoch: int, topic: TopicKey, start: int, end: int
    ) -> tuple[FetchRange, ...]:
        if end < start:
            return ()
        cov = self._coverage.get((epoch, topic), IntervalSet())
        return tuple(
            FetchRange(epoch, topic, gap_start, gap_end)
            for gap_start, gap_end in cov.uncovered_within(start, end)
        )


class RegionalRelayPipeline[P]:
    """SZ captures 10 symbols to WarmStore; SGP streams 2 live over Mux, then EOD syncs all."""

    def __init__(
        self,
        epoch: int,
        all_topics: tuple[TopicKey, ...],
        live_topics: tuple[TopicKey, ...],
    ) -> None:
        self.epoch = epoch
        self.all_topics = all_topics
        self.live_topics = live_topics
        self.sz_store: MockClickHouseWarmStore[P] = MockClickHouseWarmStore()
        self.sgp_store: MockClickHouseWarmStore[P] = MockClickHouseWarmStore()
        self.sz_server: NetServerNode[P] = NetServerNode(epoch, page_size=4, max_pages=2)
        for topic in all_topics:
            _ = self.sz_server.register(topic, warm_store=self.sz_store)
        self.sgp_mux: NetTopicMux[P] = NetTopicMux()
        for topic in live_topics:
            _ = self.sgp_mux.register(topic, Policy.ORDERED)
        self._next_req_id = 1

    def capture_sz_event(self, topic: TopicKey, ts_ns: int, payload: P) -> StreamEvent[P]:
        ev = self.sz_server.publish(topic, ts_ns, payload)
        _ = self.sz_store.insert_batch((ev,))
        return ev

    def ingest_sgp_live(self, env: Envelope[P]) -> None:
        _ = self.sgp_store.insert_batch((env.event,))

    def eod_differential_sync(self, expected_end_by_topic: dict[TopicKey, int]) -> int:
        pulled = 0
        for topic in self.all_topics:
            end_seq = expected_end_by_topic.get(topic, 0)
            if end_seq <= 0:
                continue
            missing = self.sgp_store.compute_eod_missing_ranges(self.epoch, topic, 1, end_seq)
            for req_range in missing:
                req_id = self._next_req_id
                self._next_req_id += 1
                msg: WireMsg[P] = self.sz_server.handle_req(FetchRpcReq(req_id, req_range))
                if isinstance(msg, FetchReplyMsg):
                    pulled += self.sgp_store.insert_batch(msg.reply.events)
        return pulled

    def ack_and_reclaim_sz(self, verified_up_to: int, verified_at_ns: int) -> int:
        reclaimed = 0
        for topic in self.all_topics:
            if verified_up_to <= 0:
                continue
            request = FetchRange(self.epoch, topic, 1, verified_up_to)
            destination = self.sgp_store.read_range(request)
            if len(destination) != verified_up_to or any(
                event != destination[event.id.seqnum - 1]
                for event in self.sz_store.read_range(request)
            ):
                continue
            ack = SyncAck(self.epoch, topic, verified_up_to, verified_at_ns)
            reclaimed += self.sz_store.reclaim_verified(ack)
        return reclaimed


@dataclass(frozen=True, slots=True)
class AlignedTick:
    ts_ns: int
    leg_a: int
    leg_b: int


class GaloisAsOfLog:
    """Exact timestamp join of two ordered streams."""

    def __init__(self) -> None:
        self._a: dict[int, int] = {}
        self._b: dict[int, int] = {}
        self._emitted_ts: set[int] = set()

    def on_leg_a(self, ts_ns: int, value: int) -> AlignedTick | None:
        self._a[ts_ns] = value
        return self._try_emit(ts_ns)

    def on_leg_b(self, ts_ns: int, value: int) -> AlignedTick | None:
        self._b[ts_ns] = value
        return self._try_emit(ts_ns)

    def _try_emit(self, ts_ns: int) -> AlignedTick | None:
        if ts_ns in self._emitted_ts:
            return None
        val_a = self._a.get(ts_ns)
        val_b = self._b.get(ts_ns)
        if val_a is None or val_b is None:
            return None
        self._emitted_ts.add(ts_ns)
        return AlignedTick(ts_ns=ts_ns, leg_a=val_a, leg_b=val_b)


class CopperSpread:
    """Computes spread between two aligned copper legs."""

    def compute(self, tick: AlignedTick) -> int:
        return tick.leg_a - tick.leg_b


class RollingZScore:
    """Rolling population Z-score over a fixed-size window."""

    def __init__(self, window: int = 8) -> None:
        if window <= 0:
            raise InvalidWindowSizeError(window)
        self._window = window
        self._history: deque[int] = deque(maxlen=window)

    def update(self, value: int) -> float | None:
        score: float | None = None
        if len(self._history) == self._window:
            sigma = pstdev(self._history)
            if sigma > 0:
                score = (value - mean(self._history)) / sigma
        self._history.append(value)
        return score


@dataclass(frozen=True, slots=True)
class SignalOutput:
    ts_ns: int
    spread: int
    z_score: float | None
    joint_health: StreamHealth
    gated_signal: float | None


class SignalGate:
    """Evaluate only when both legs are current and healthy."""

    def evaluate(
        self,
        *,
        ts_ns: int,
        spread: int,
        z_score: float | None,
        health_a: StreamHealth,
        health_b: StreamHealth,
        mode: EmissionMode,
    ) -> SignalOutput:
        joint = health_a.meet(health_b)
        gated = (
            z_score
            if joint is StreamHealth.HEALTHY and mode is not EmissionMode.REPLAY_HISTORICAL
            else None
        )
        return SignalOutput(
            ts_ns=ts_ns,
            spread=spread,
            z_score=z_score,
            joint_health=joint,
            gated_signal=gated,
        )


class DerivedBilegFactorConsumer:
    """Pairs GaloisAsOfLog + CopperSpread + RollingZScore + SignalGate over two legs."""

    def __init__(self, window: int = 8) -> None:
        self.asof = GaloisAsOfLog()
        self.spread_calc = CopperSpread()
        self.zscore = RollingZScore(window=window)
        self.gate = SignalGate()
        self.outputs: list[SignalOutput] = []
        self._a: Envelope[int] | None = None
        self._b: Envelope[int] | None = None

    def on_leg_a_envelope(
        self, env: Envelope[int], health_a: StreamHealth, health_b: StreamHealth
    ) -> SignalOutput | None:
        self._a = env
        aligned = self.asof.on_leg_a(env.event.ts_ns, env.event.payload)
        return self._score_aligned(aligned, health_a, health_b)

    def on_leg_b_envelope(
        self, env: Envelope[int], health_a: StreamHealth, health_b: StreamHealth
    ) -> SignalOutput | None:
        self._b = env
        aligned = self.asof.on_leg_b(env.event.ts_ns, env.event.payload)
        return self._score_aligned(aligned, health_a, health_b)

    def _score_aligned(
        self,
        aligned: AlignedTick | None,
        health_a: StreamHealth,
        health_b: StreamHealth,
    ) -> SignalOutput | None:
        if aligned is None:
            return None
        spread = self.spread_calc.compute(aligned)
        z = self.zscore.update(spread)
        if (
            self._a is not None
            and self._b is not None
            and self._a.event.ts_ns == self._b.event.ts_ns == aligned.ts_ns
            and self._a.mode is not EmissionMode.REPLAY_HISTORICAL
            and self._b.mode is not EmissionMode.REPLAY_HISTORICAL
            and health_a.meet(health_b) is StreamHealth.HEALTHY
        ):
            out = self.gate.evaluate(
                ts_ns=aligned.ts_ns,
                spread=spread,
                z_score=z,
                health_a=health_a,
                health_b=health_b,
                mode=self._a.mode,
            )
        else:
            out = SignalOutput(aligned.ts_ns, spread, z, health_a.meet(health_b), None)
        self.outputs.append(out)
        return out
