"""Run the isolated comparison or a Streamfront-only smoke via audit/run.sh."""

import argparse
import asyncio
import json
import logging
import math
import os
import platform
import sys
from importlib.metadata import version

from .bench import filled, live, throughput
from .common import endpoint
from .conformance import conformance
from .smoke import smoke
from .streamfront import run_server

BACKENDS = ("streamfront", "redis", "nats")


def report(name: str, backend: str, result: object) -> None:
    record = {"test": name, "backend": backend, "result": result}
    sys.stdout.write(json.dumps(record, sort_keys=True) + "\n")
    sys.stdout.flush()


async def run(args: argparse.Namespace) -> None:
    if args.action == "serve":
        await run_server("0.0.0.0", 8765)
        return
    selected = list(BACKENDS) if args.backend == "all" else [args.backend]
    report(
        "platform",
        args.backend,
        {
            "python": platform.python_version(),
            "arch": platform.machine(),
            "libraries": {name: version(name) for name in ("websockets", "redis", "nats-py")},
        },
    )
    for name in selected:
        if args.action == "footprint":
            async with filled(endpoint(name)) as shape:
                report("loaded", name, shape)
                await asyncio.sleep(5)
        if args.action in ("check", "all"):
            report("conformance", name, await conformance(endpoint(name)))
        if args.action in ("smoke", "all"):
            for _ in range(args.smokes):
                result = await smoke(endpoint(name), args.cut, args.budget)
                report("smoke", name, result)
            result = await smoke(endpoint(name), 5.5, 5, expect_timeout=True)
            report("deadline", name, result)
    if args.action in ("bench", "all"):
        for trial in range(args.trials):
            for name in selected:
                result = {
                    "trial": trial + 1,
                    "live": [await live(endpoint(name), n, args.samples) for n in (1, 50)],
                    "throughput": await throughput(endpoint(name), args.samples),
                }
                report("bench", name, result)
            selected = selected[1:] + selected[:1]


def main() -> None:
    if not __debug__:
        sys.exit("Run without -O to enable validation")
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["check", "bench", "smoke", "serve", "footprint", "all"])
    parser.add_argument("backend", nargs="?", choices=[*BACKENDS, "all"], default="all")
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--samples", type=int, default=2000)
    parser.add_argument("--smokes", type=int, default=1)
    parser.add_argument("--cut", type=float, default=5)
    parser.add_argument("--budget", type=float, default=15)
    args = parser.parse_args()
    if min(args.smokes, args.trials, args.samples) <= 0 or not all(
        math.isfinite(n) and n > 0 for n in (args.cut, args.budget)
    ):
        parser.error("All counts and durations must be positive and finite")
    if args.action != "serve" and not os.environ.get("AUDIT_ISOLATED"):
        parser.error("Use audit/run.sh to provision an isolated network")
    logging.basicConfig(level=logging.WARNING)
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
