"""Deterministic link emulator driving the public ordered receiver. All times in ms."""

import heapq
import json
import logging
import math
import sys
from dataclasses import asdict, dataclass, field

from foundation_model import (
    AgeBudget,
    ConnOpened,
    Envelope,
    EventId,
    FetchReplyMsg,
    NetConfig,
    NetServerNode,
    NodeStep,
    OpenSocket,
    ProdNetNode,
    RxWire,
    SendWire,
    SignalProcessor,
    StreamHealth,
    SubAck,
    Tick,
    TopicKey,
    WireEvent,
    WireHeartbeat,
    WireMsg,
)

TOPIC = TopicKey("ORIGIN", "TEST", "S", "TRADE")
NANO = 1_000_000
FRAME = 1000
CONTROL = 64
INTERVAL = 10
TOTAL = 400
BUDGET = 100


@dataclass(frozen=True)
class Link:
    name: str
    bytes_ms: int = 400
    forward: int = 5
    reverse: int = 5
    jitter: int = 0
    blackout: tuple[int, int] = (0, 0)
    skew: int = 0
    uncertainty: int = 0
    lose_ack: bool = False
    drop_every: int = 0
    queue_bytes: int = 32000
    timeout: int = 1500
    retained: int = 512
    chunk: int = 12


@dataclass(order=True)
class Arrival:
    due: int
    serial: int
    message: RxWire[int] | SendWire | ConnOpened = field(compare=False)


@dataclass
class Sum:
    value: int = 0
    updates: int = 0
    calls: int = 0

    def update_state(self, env: Envelope[int]) -> bool:
        self.updates += 1
        assert env.event.payload == self.updates
        self.value += env.event.payload
        return True

    def evaluate_signal(self, env: Envelope[int]) -> int:
        self.calls += 1
        n = env.event.id.seqnum
        assert self.value == n * (n + 1) // 2
        return n


class Simulation:
    def __init__(self, link: Link) -> None:
        if (
            min(link.bytes_ms, link.queue_bytes, link.retained, link.timeout) <= 0
            or min(link.forward, link.reverse, link.jitter, link.uncertainty) < 0
        ):
            message = "invalid link"
            raise ValueError(message)
        self.link = link
        self.budget = AgeBudget(BUDGET * NANO, link.uncertainty * NANO)
        cfg = NetConfig(
            fetch_timeout_ns=link.timeout * NANO,
            liveness_ttl_ns=2200 * NANO,
            connect_timeout_ns=2000 * NANO,
            max_fetch_chunk=link.chunk,
            max_pending_window=24,
            backoff_base_ns=50 * NANO,
        )
        self.node = ProdNetNode[int](TOPIC, config=cfg, cursor=EventId(1, TOPIC, 0))
        self.model = Sum()
        self.processor: SignalProcessor[int, int] = SignalProcessor(
            self.model, cursor=EventId(1, TOPIC, 0)
        )
        self.server = NetServerNode[int](1, page_size=1, max_pages=link.retained)
        _ = self.server.register(TOPIC)
        self.pending: list[Arrival] = []
        self.now = self.serial = self.free = self.peak = self.dropped = self.bytes = self.repair = 0
        self.ages: list[int] = []
        self.decisions: list[int] = []
        self.last_signal_ms = self.longest_gap_ms = 0
        self.expired = self.max_lag = self.lag_at_stop = self.sent = 0
        self.stopped: int | None = None
        self.lost_ack = False

    def schedule(self, due: int, item: RxWire[int] | SendWire | ConnOpened) -> None:
        self.serial += 1
        heapq.heappush(self.pending, Arrival(due, self.serial, item))

    def blocked(self) -> bool:
        return self.link.blackout[0] <= self.now < self.link.blackout[1]

    def send(self, conn: int, msg: WireMsg[int]) -> None:
        link = self.link
        if isinstance(msg, SubAck) and link.lose_ack and not self.lost_ack:
            self.lost_ack = True
            self.dropped += 1
            return
        if self.blocked() or (
            isinstance(msg, WireEvent)
            and link.drop_every
            and msg.event.id.seqnum % link.drop_every == 0
        ):
            self.dropped += 1
            return
        size = FRAME if isinstance(msg, WireEvent) else CONTROL
        if isinstance(msg, FetchReplyMsg):
            size += len(msg.reply.events) * FRAME
        queued = max(0, self.free - self.now * link.bytes_ms)
        if queued + size > link.queue_bytes:
            self.dropped += 1
            return
        self.peak = max(self.peak, queued + size)
        self.bytes += size
        if isinstance(msg, FetchReplyMsg):
            self.repair += size
        self.free = self.now * link.bytes_ms + queued + size
        delay = (self.serial * 7919) % (link.jitter + 1)
        due = math.ceil(self.free / link.bytes_ms) + link.forward + delay
        self.schedule(due, RxWire(conn, msg, due * NANO))

    def fresh(self, env: Envelope[int]) -> bool:
        age = self.now - env.event.ts_ns // NANO + self.link.skew
        self.ages.append(age)
        ok = self.budget.accepts(env.event.ts_ns, (self.now + self.link.skew) * NANO)
        self.expired += int(not ok)
        return ok

    def consume(self, step: NodeStep[int]) -> None:
        for cmd in step.socket_cmds:
            if isinstance(cmd, OpenSocket):
                due = self.now + self.link.forward + self.link.reverse + 1
                self.schedule(due, ConnOpened(cmd.conn_gen, due * NANO))
            elif isinstance(cmd, SendWire):
                self.bytes += CONTROL
                if self.blocked():
                    self.dropped += 1
                else:
                    self.schedule(self.now + self.link.reverse, cmd)
        decision = self.processor.on_step(step, self.node, fresh=self.fresh)
        if decision is not None:
            assert self.node.current_head == EventId(1, TOPIC, decision)
            assert self.link.uncertainty <= self.ages[-1] <= BUDGET - self.link.uncertainty
            assert not self.decisions or decision > self.decisions[-1]
            self.decisions.append(decision)
            self.longest_gap_ms = max(self.longest_gap_ms, self.now - self.last_signal_ms)
            self.last_signal_ms = self.now

    def publish(self) -> None:
        conn = self.node.transport.conn_gen
        connected = conn is not None and self.node.transport.is_connected
        if self.now % INTERVAL == 0 and self.sent < TOTAL:
            self.sent += 1
            event = self.server.publish(TOPIC, self.now * NANO, self.sent)
            if connected and conn is not None:
                self.send(conn, WireEvent(event))
        if connected and conn is not None and self.now % 200 == 0:
            self.send(conn, WireHeartbeat(self.server.heartbeat(TOPIC, self.now * NANO)))

    def run(self) -> dict[str, object]:
        stop = TOTAL * INTERVAL
        for ms in range(1, stop + 20001):
            self.now = ms
            self.publish()
            if ms % 5 == 1:
                self.consume(self.node.step(Tick(ms * NANO)))
            while self.pending and self.pending[0].due <= ms:
                item = heapq.heappop(self.pending).message
                if isinstance(item, SendWire):
                    self.send(item.conn_gen, self.server.handle_req(item.req))
                else:
                    self.consume(self.node.step(item))
            self.max_lag = max(self.max_lag, self.sent - self.node.last_seq)
            if ms == stop:
                self.lag_at_stop = self.sent - self.node.last_seq
            if self.node.health is StreamHealth.FAULTED:
                break
            if ms >= stop and self.node.current_head == EventId(1, TOPIC, TOTAL):
                self.stopped = ms - stop
                break
        return self.report()

    def report(self) -> dict[str, object]:
        ages = sorted(self.ages)
        telemetry = self.node.telemetry
        assert self.model.updates == self.node.last_seq
        assert self.model.calls == len(self.decisions)
        assert self.peak <= self.link.queue_bytes and telemetry.peak_pending_len <= 24
        return {
            "link": asdict(self.link),
            "published": self.sent,
            "cursor": self.node.last_seq,
            "health": self.node.health.name,
            "peak_lag": self.max_lag,
            "lag_at_stop": self.lag_at_stop if self.sent == TOTAL else None,
            "drain_ms": self.stopped,
            "queue_peak_bytes": self.peak,
            "modeled_bytes": self.bytes,
            "repair_bytes": self.repair,
            "dropped_frames": self.dropped,
            "retries": telemetry.fetch_retries,
            "reconnects": telemetry.reconnects,
            "peak_pending": telemetry.peak_pending_len,
            "decisions": len(self.decisions),
            "observation_ms": self.now,
            "longest_silence_ms": max(self.longest_gap_ms, self.now - self.last_signal_ms),
            "last_signal_ms": self.last_signal_ms or None,
            "expired": self.expired,
            "candidate_age_ms": {
                str(p): ages[math.ceil(len(ages) * p / 100) - 1] if ages else None
                for p in (50, 99, 99.9)
            },
        }


SCENARIOS = (
    Link("local"),
    Link("cross_coast", forward=35, reverse=35),
    Link("satellite_jitter", forward=18, reverse=37, jitter=90, drop_every=13),
    Link("long_rtt_small_window", forward=500, reverse=500),
    Link("long_rtt", forward=500, reverse=500, chunk=192, queue_bytes=256000, timeout=2500),
    Link("saturated", bytes_ms=60),
    Link("partition", blackout=(500, 3300)),
    Link("expired_history", blackout=(500, 3300), retained=32),
    Link("clock_uncertain", uncertainty=60),
    Link("future_clock", skew=-50),
    Link("lost_subscription", lose_ack=True),
    Link("timeout_storm", forward=400, reverse=400, timeout=150, drop_every=5),
    Link("permanent_partition", blackout=(0, 30000)),
    # A 256-row reply takes longer than the 1 s default timeout: late replies must still count.
    Link(
        "slow_repair_2mbps",
        bytes_ms=250,
        forward=30,
        reverse=30,
        blackout=(500, 3300),
        chunk=256,
        queue_bytes=600_000,
        timeout=1000,
    ),
)


def measure_links() -> dict[str, dict[str, object]]:
    results = {scenario.name: Simulation(scenario).run() for scenario in SCENARIOS}
    for name in (
        "local",
        "cross_coast",
        "satellite_jitter",
        "long_rtt",
        "saturated",
        "partition",
        "clock_uncertain",
        "future_clock",
        "lost_subscription",
        "slow_repair_2mbps",
    ):
        assert results[name]["cursor"] == TOTAL and results[name]["health"] == "HEALTHY", name
    for name in (
        "long_rtt",
        "long_rtt_small_window",
        "clock_uncertain",
        "future_clock",
        "permanent_partition",
        "timeout_storm",
    ):
        assert results[name]["decisions"] == 0, name
    assert results["expired_history"]["health"] == "FAULTED"
    assert results["permanent_partition"]["drain_ms"] is None
    return results


if __name__ == "__main__":
    if not __debug__:
        message = "assertions are required"
        raise RuntimeError(message)
    logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stdout)
    logging.getLogger(__name__).info("%s", json.dumps(measure_links(), indent=2))
