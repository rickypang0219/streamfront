"""Reconstruct the archived interval and retain the unedited input separately."""

import json
import sys
import time
from dataclasses import asdict
from pathlib import Path

from showcase.continuity import repair_binance_capture


def restore(data: Path, output: Path) -> None:
    original = data / "baseline.jsonl"
    trades, added = repair_binance_capture(
        original,
        data / "binance-aggTrades.json",
        start=3640000365,
        end=3640000551,
        received_ns=time.time_ns(),
    )
    depth = [
        row
        for line in original.read_text().splitlines()
        if (row := json.loads(line))["type"] != "trade"
    ]
    rows = [{"type": "trade", **asdict(t)} for t in trades] + depth
    assert len(added) == 37 and len(trades) == 187 and len(depth) == 80
    rows.sort(key=lambda row: row["event_ts_ns"])
    output.write_text("".join(json.dumps(row) + "\n" for row in rows))
    Path("backfill.json").write_text(
        json.dumps(
            {
                "inserted": added,
                "trades": len(trades),
                "depth": len(depth),
                "clock": "recovered rows use local backfill time",
            },
            indent=2,
        )
        + "\n"
    )


if __name__ == "__main__":
    restore(Path(sys.argv[1]), Path(sys.argv[2]))
