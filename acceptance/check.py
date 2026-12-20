"""Reject vacuous evidence and verify that every repaired rule can still fail."""

import json
import shutil
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

FAULTS = {
    "python_decides_only_107": ("callbacks", "python.requested.evaluations", [103, 107]),
    "rust_decides_only_107": ("callbacks", "rust.requested.evaluations", [104, 107]),
    "reference_holds_on_stale_or_pending": ("callbacks", "rust.stale_input.evaluations", [107]),
    "fixture_continuous_aggregate_ids": ("source-check", "fixture.missing_agg_ids", [1]),
    "vendor_loss_visible_downstream": (
        "overflow",
        "",
        {"vendor_drops": 3, "collector_gaps_detected": 0, "final_health": "HEALTHY"},
    ),
    "content_conflict_reconciled": ("two-servers", "conflicting_version.payload_mismatches", 1),
    "http_reclaim_refuses_false_ack": ("two-servers", "early_ack.source_deleted", 12),
}


def read(name: str) -> dict[str, Any]:
    return json.loads(Path(f"{name}.json").read_text())


def validate() -> None:
    gates = read("gates")
    assert not gates["failed"] and list(map(len, gates["rules"].values())) == [20, 13, 11, 11]
    assert all(v is True for group in gates["rules"].values() for v in group.values())
    for kind, count in (("TRADE", 187), ("DEPTH", 80)):
        sample = read("backfill-db")[kind]
        assert sample["event_and_payload_equal"] and sample["db_roundtrip_equal"]
        assert sample["table_rows"] == sample["recovered"] == count
        assert read("live-e2e")[kind]["equal_rows"] > 0
    assert read("two-servers")["conflicting_version"]["retransmitted"] == 1
    assert read("two-servers")["early_ack"]["source_remaining"] == 12
    assert read("restart-check")["cold_fetch"] == 80
    assert read("overflow")["recovered_head_from_synthetic_log"] == 10004


def export_summary() -> None:
    live = read("live-e2e")
    result = {
        "scope": "One public perpetual feed, loopback subscriber and local HTTP storage",
        "rows_received": live["received"],
        "equal_rows": {kind: live[kind]["equal_rows"] for kind in ("DEPTH", "TRADE")},
        "decision_ns": live["receive_to_decision"],
        "insert_response_ns": live["receive_to_insert_response"],
        "max_factor_errors": live["factors"]["max_abs_error_obi_microprice_reservation"],
        "repaired_rows": {k: v["recovered"] for k, v in read("backfill-db").items()},
        "storage": read("two-servers"),
        "restart": read("restart-check"),
        "pressure": read("overflow"),
    }
    Path("summary.json").write_text(json.dumps(result, indent=2) + "\n")


def negative_controls() -> None:
    with TemporaryDirectory() as tmp:
        folder = Path(tmp)
        for file in [*Path().glob("*.json"), Path("rust-audit.log")]:
            shutil.copyfile(file, folder / file.name)
        for rule, (source, path, value) in FAULTS.items():
            target = folder / f"{source}.json"
            data = read(source)
            if path:
                *prefix, key = path.split(".")
                node = data
                for field in prefix:
                    node = node[field]
                node[key] = value
            else:
                data = value
            target.write_text(json.dumps(data))
            result = subprocess.run(
                [sys.executable, "gate_check.py", tmp, "--with-recorded-integration"],
                stdout=subprocess.PIPE,
                check=False,
            )
            assert result.returncode == 1 and json.loads(result.stdout)["failed"] == [rule], rule
            shutil.copyfile(target.name, target)
    Path("controls.json").write_text(json.dumps(list(FAULTS), indent=2) + "\n")
    sys.stdout.write("55/55 gates passed, 7/7 negative controls detected\n")


if __name__ == "__main__":
    if not __debug__:
        sys.exit("Assertions required")
    validate()
    negative_controls()
    export_summary()
