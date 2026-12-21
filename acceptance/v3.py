"""Run the ten V3 gates and their shared Lean oracles. Emit JSON only after success."""

import json
import os
import re
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
PROOFS = ROOT / "proofs"
RUST = ROOT / "foundation-rs"
CHECKS = (
    "eligibility and single-use commit",
    "relay progress and decision trace",
    "epoch invalidation and reseed",
    "monotone checkpoint",
    "bounded outage recovery",
    "local recorder under reconnect churn",
    "RAM-only WAN requests",
    "complete aligned dependencies",
    "delta baseline loss",
    "independent mailbox policies",
)


def run(*cmd: str) -> str:
    result = subprocess.run(
        cmd,
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
        env={**os.environ, "PYTEST_ADDOPTS": "", "CARGO_TERM_COLOR": "never"},
    )
    if result.returncode:
        sys.stderr.write(result.stdout + result.stderr)
        sys.exit(result.returncode)
    return result.stdout


def evidence(names: list[str]) -> dict[int, str]:
    gates: dict[int, str] = {}
    for name in names:
        match = re.fullmatch(r"(?:test_)?v3_(\d\d)_(.*)", name)
        if match:
            index = int(match.group(1))
            if index in gates:
                sys.exit(f"Duplicate gate {index}")
            gates[index] = name
    if sorted(gates) != list(range(1, len(CHECKS) + 1)):
        sys.exit(f"Incomplete evidence {gates}")
    for suffix in ("lean_composition_vectors", "lean_composition_traces"):
        if sum(n.removeprefix("test_") == suffix for n in names) != 1:
            sys.exit(f"Missing oracle {suffix}")
    return gates


def python_cases() -> list[str]:
    with TemporaryDirectory() as tmp:
        report = Path(tmp) / "test.xml"
        run(
            sys.executable,
            "-m",
            "pytest",
            "-q",
            "-p",
            "no:cacheprovider",
            "examples/test_v3.py",
            "examples/test_v3_edges.py",
            "--junitxml",
            str(report),
        )
        cases = ET.parse(report).findall(".//testcase")
        for case in cases:
            if any(case.find(tag) is not None for tag in ("error", "failure", "skipped")):
                sys.exit(f"Unverified test {case.attrib['name']}")
        return [case.attrib["name"] for case in cases]


def rust_cases() -> list[str]:
    out = run(
        "cargo",
        "test",
        "--locked",
        "--offline",
        "--manifest-path",
        str(RUST / "Cargo.toml"),
        "--test",
        "v3",
        "--",
        "--format",
        "pretty",
    )
    if "0 ignored" not in out or "0 filtered out" not in out:
        sys.exit(out)
    return re.findall(r"^test (\w+) \.\.\. ok$", out, re.MULTILINE)


def main() -> None:
    if not __debug__:
        sys.exit("Assertions required")
    pinned = (PROOFS / "lean-toolchain").read_text().strip().split(":v")[-1]
    if f"version {pinned}," not in run(os.environ.get("LEAN", "lean"), "--version"):
        sys.exit(f"Use Lean {pinned} as pinned in proofs/lean-toolchain")
    proof = run("sh", "proofs/check.sh")
    if "'Composition.traceRefinement'" not in proof:
        sys.exit("Missing trace proof")
    py, rs = python_cases(), rust_cases()
    a, b = evidence(py), evidence(rs)
    result = {
        "scope": "deterministic in-process tests with virtual clocks and instrumented sinks",
        "lean": pinned,
        "oracles": {
            name: len((PROOFS / f"{name}.csv").read_text().splitlines())
            for name in ("composition", "traces")
        },
        "python_tests": len(py),
        "rust_tests": len(rs),
        "passed": len(a.keys() & b.keys()),
        "gates": [
            {"id": i, "check": desc, "python": a[i], "rust": b[i]}
            for i, desc in enumerate(CHECKS, 1)
        ],
    }
    sys.stdout.write(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
