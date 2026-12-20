"""Regenerate the deterministic offline fixture. All prices, sizes and IDs are invented."""

import json

from .crypto_adaptor import SYNTHETIC_CAPTURE


def _record(index: int, kind: str) -> dict[str, object]:
    ts_ns = 1_700_000_000_000_000_000 + index * 100_000_000
    price = 40_000 + (index * 7 % 13) - 6
    row: dict[str, object] = {
        "type": kind,
        "exchange_code": "SYNTHETIC",
        "symbol": "BTC/USDT:USDT",
        "event_ts_ns": ts_ns,
        "recv_ts_ns": ts_ns + 250_000,
        "source_id": index + 1,
    }
    if kind == "trade":
        row.update(px=price, qx=(1 + index % 6) / 100, side="buy" if index % 2 else "sell")
    else:
        bids = [[price - (n + 1) / 10, (1 + (index * 3 + n) % 7) / 10] for n in range(5)]
        asks = [[price + (n + 1) / 10, (1 + (index + 2 * n) % 5) / 10] for n in range(5)]
        row.update(
            bids=bids,
            asks=asks,
            px_bid=bids[0][0],
            qx_bid=bids[0][1],
            px_ask=asks[0][0],
            qx_ask=asks[0][1],
        )
    return row


def main() -> None:
    rows = [
        _record(i, kind)
        for i in range(150)
        for kind in (("trade", "depth") if i < 80 else ("trade",))
    ]
    SYNTHETIC_CAPTURE.parent.mkdir(exist_ok=True)
    SYNTHETIC_CAPTURE.write_text(
        "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in rows),
        encoding="utf-8",
    )


if __name__ == "__main__":
    main()
