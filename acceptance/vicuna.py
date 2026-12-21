"""Optional contract check against an installed vicuna-bbg PriceAdaptor package."""

import json
import sys
from dataclasses import replace

from priceadaptor.messages import Depth10
from priceadaptor.trade_extract import PATradeExtractor

from examples.vicuna_livehub import VicunaLeg
from foundation_model import AgeBudget
from foundation_model.v3 import Delivery, Frame, Notice


def check() -> dict[str, int]:
    source = Depth10("SHFE-39602022", "cu2609", (10.0,), (5,), (11.0,), (2,), None, None, 0)
    oracle = PATradeExtractor()
    leg = VicunaLeg[Depth10]("SZ", source.exchange, source.contract, 1, AgeBudget(100, 0))
    ui = leg.subscribe_depth(1)
    records = leg.trades.subscribe(1, Delivery.COMPLETE, 16)
    frames = 0
    trades = 0
    for session in (1, 2):
        if session > 1:
            oracle.reset()
            assert leg.on_session(session)
            assert isinstance(ui.poll(), Notice)
            assert isinstance(records.poll(), Notice)
        for size in (1 if session == 1 else None, 1, 2, None, 2, 3, 3, 4):
            frames += 1
            depth = replace(source, trade_px=10.0 if size else None, trade_sz=size, recv_ts=frames)
            expected = oracle.on_depth(depth)
            received = leg.deliver(depth, session)
            if expected is None:
                assert received is None and records.poll() is None
                continue
            assert received is not None and records.poll() == received
            assert (received.event.payload.price, received.event.payload.size) == expected
            assert received.event.id.epoch == session
            trades += 1
        latest = ui.poll()
        assert isinstance(latest, Frame) and latest.event.payload.recv_ts == frames
        assert ui.poll() is None
    assert trades == 7
    return {"sessions": 2, "images": frames, "trades": trades}


if __name__ == "__main__":
    if not __debug__:
        sys.exit("Assertions required")
    sys.stdout.write(json.dumps(check()) + "\n")
