"""Fault injection against the pinned vendor writer. No network is needed."""

import asyncio
import json
from pathlib import Path
from typing import TYPE_CHECKING

from capture import SYMBOL
from overflow import synthetic
from src.crypto_aggregator import server

from foundation_model import (
    ConnOpened,
    EventId,
    NetServerNode,
    ProdNetNode,
    RxWire,
    SendWire,
    SignalProcessor,
    StreamHealth,
    Tick,
)
from showcase import CryptoFeedPublisher, MarketTick
from showcase.continuity import ContinuousTrades, SourceGap
from showcase.recovery import MeasuredEngine

if TYPE_CHECKING:
    from showcase.quant_mm import QuoteDecision


class Sink:
    def __init__(self) -> None:
        self.messages: list[str] = []
        self.closed = 0

    async def send(self, data: str) -> None:
        self.messages.append(data)

    async def close(self, *, code: int, reason: str) -> None:
        assert reason
        self.closed = code


def replay(publisher: CryptoFeedPublisher, anchor: EventId, start: int, log: list[str]) -> int:
    feed = ContinuousTrades(publisher, "BINANCE", SYMBOL, start)
    for frame in log[start - 1 :]:
        event = feed.receive(json.loads(frame))
        assert event and event.id.seqnum == event.payload.source_id
    node = ProdNetNode[MarketTick](anchor.topic, cursor=EventId(anchor.epoch, anchor.topic, 0))
    model = MeasuredEngine()
    processor: SignalProcessor[MarketTick, QuoteDecision] = SignalProcessor(model)
    _ = node.step(Tick(0))
    step = node.step(ConnOpened(1, 1))
    for now in range(2, len(log) + 4):
        if not step.socket_cmds:
            break
        (cmd,) = step.socket_cmds
        assert isinstance(cmd, SendWire)
        step = node.step(RxWire(1, publisher.server.handle_req(cmd.req), now))
        _ = processor.on_step(step, node, fresh=True)
    assert node.health is StreamHealth.HEALTHY
    assert model.updates == list(range(1, len(log) + 1))
    assert model.evaluations == [len(log)]
    return node.last_seq


async def exercise() -> None:
    publisher = CryptoFeedPublisher(NetServerNode[MarketTick](1, page_size=256, max_pages=64))
    guard = ContinuousTrades(publisher, "BINANCE", SYMBOL, 1)
    sink = Sink()
    client = server.Client(sink)
    cap = client.q.maxsize
    log = [synthetic(n) for n in range(1, cap + 5)]
    client.send(log[0])
    first = guard.receive(json.loads(client.q.get_nowait()))
    assert first and first.payload.source_id == first.id.seqnum == 1
    for record in log[1:]:
        client.send(record)
    await asyncio.wait_for(client.writer(), 2)
    assert len(sink.messages) == 1 and sink.closed == 1013 and client.dropped == cap + 3
    notice = json.loads(sink.messages[0])
    assert notice["type"] == "gap" and notice["discarded"] == cap + 1
    for raw in (notice, json.loads(synthetic(cap + 5))):
        try:
            guard.receive(raw)
        except SourceGap:
            assert guard.health is StreamHealth.FAULTED
        else:
            message = "loss did not quarantine the collector"
            raise AssertionError(message)
    assert guard.next_id == 2 and publisher.server.heartbeat(first.id.topic, 1).latest_seqnum == 1
    report = {
        "queue_limit": cap,
        "recovered_head_from_synthetic_log": replay(publisher, first.id, guard.next_id, log),
        "offered": cap + 4,
        "vendor_drops": client.dropped,
        "collector_gaps_detected": int(guard.health is StreamHealth.FAULTED),
        "final_health": guard.health.name,
        "notice": notice,
        "close_code": sink.closed,
    }
    Path("overflow.json").write_text(json.dumps(report, indent=2) + "\n")


async def main() -> None:
    try:
        await exercise()
    finally:
        await server.hub.close()


if __name__ == "__main__":
    asyncio.run(main())
