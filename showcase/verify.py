"""Compare SC-121 callback traces and six numeric outputs across both implementations."""

import json
import logging
import math
import subprocess
import sys
from dataclasses import asdict
from pathlib import Path
from typing import TypedDict

from .recovery import Trace, measure

LOG = logging.getLogger(__name__)
ROOT = Path(__file__).resolve().parents[1]
TOLERANCE = 1e-8


class RustTrace(TypedDict):
    cursor_before_repair: int
    buffered: int
    requests: list[list[int]]
    updates: list[int]
    evaluations: list[int]
    active: list[int]
    duplicate_rows: int
    matches_clean: bool
    sigma: float
    factors: list[float] | None


def _check_case(name: str, python: Trace, rust: RustTrace) -> float:
    head = {"later_live": 108, "newer_heartbeat": 109}.get(name, 107)
    expected = [head] if name != "stale_input" else []
    requests = [(103, 104)]
    if name == "gap_at_106":
        requests.append((106, 106))
    if name == "newer_heartbeat":
        requests.append((108, 109))
    assert python.cursor_before_repair == rust["cursor_before_repair"] == 102
    assert python.buffered == rust["buffered"]
    assert python.requests == requests
    assert rust["requests"] == [list(r) for r in requests]
    assert python.updates == rust["updates"] == list(range(103, head + 1))
    assert python.evaluations == rust["evaluations"] == expected
    assert python.active == rust["active"] == expected
    assert python.duplicate_rows == rust["duplicate_rows"] == 0
    assert python.matches_clean and rust["matches_clean"]
    assert math.isclose(python.sigma, rust["sigma"], rel_tol=0, abs_tol=TOLERANCE)
    if not expected:
        assert python.factors is None and rust["factors"] is None
        return abs(python.sigma - rust["sigma"])
    prices = rust["factors"]
    assert python.factors is not None and prices is not None
    assert len(python.factors) == len(prices) == 6
    errors = [abs(a - b) for a, b in zip(python.factors, prices, strict=True)]
    assert all(error <= TOLERANCE for error in errors)
    return max(errors)


def verify() -> dict[str, object]:
    if not __debug__:
        message = "run without -O so all acceptance assertions execute"
        raise RuntimeError(message)
    rust_run = subprocess.run(
        [
            "cargo",
            "run",
            "--offline",
            "--locked",
            "--quiet",
            "--manifest-path",
            str(ROOT / "foundation-rs" / "Cargo.toml"),
            "--example",
            "prod_scorecard_bench",
            "--",
            "--recovery",
        ],
        capture_output=True,
        check=False,
        text=True,
    )
    if rust_run.returncode:
        raise RuntimeError(rust_run.stderr)
    rust: dict[str, RustTrace] = json.loads(rust_run.stdout)
    python = measure()
    assert len(python) == 6 and python.keys() == rust.keys()
    errors = {name: _check_case(name, trace, rust[name]) for name, trace in python.items()}
    return {
        "cases_passed": len(errors),
        "max_abs_error": max(errors.values()),
        "tolerance": TOLERANCE,
        "python": {name: asdict(trace) for name, trace in python.items()},
        "rust": rust,
    }


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stdout)
    LOG.info("%s", json.dumps(verify(), indent=2))
