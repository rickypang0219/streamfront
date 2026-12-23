# Can a disconnected reader catch up without skipping a row?

A subscriber has applied 102. Its socket breaks for five seconds. The publisher
keeps sending two rows per second. The reader needs 103 through 112 even if
nothing new arrives when the socket reopens.

Run this at the root of a Streamfront checkout with Bash and Docker running.
The first build needs access to the image registry and Python packages.

```sh
bash audit/run.sh
```

Look for **two** JSON results after the platform details.

- `smoke` must report `recovered`, `witness_during_cut=10`, `replayed=10`
  and `after_live_resumed=113`. Missing, duplicate and out-of-order counts
  must all be zero. The test compares the complete byte sequence.
- `deadline` must report `deadline after 102`. This second outage lasts
  5.5 seconds with only a 5 second retry budget. It passes only if the
  subscriber reports the gap and stays at 102.

The command exits nonzero on a failed check. A normal run takes at least
10.5 seconds after startup. Build errors and failed tests go to stderr.
A real market feed, login and database are unnecessary.

## What actually breaks?

```text
publisher ──────────────> retained stream ──────────> witness
                                │
                                └── TCP proxy ──> subscriber
                                       X
```

[The proxy](smoke.py) aborts the existing subscriber connection and closes the
listening socket. New connections fail until it opens again. An independent
reader checks each publication during the outage. The test waits for 112 to
be applied **before** sending 113, so a reader that depends on another tick
to notice the gap will fail.

[The subscriber](subscriber.py) reads the current head, requests up to 64
rows at a time and advances its in-memory cursor after each successful apply.
It checks the epoch and exact next sequence. A timeout or refused connection
starts a 15 second recovery budget from the first observed failure. Retries
start at 50 ms and double up to 500 ms. A missing prefix or an ambiguous
sink error stops delivery. The caller owns any new baseline.

This test uses a synthetic single-writer stream. The Streamfront adapter
wraps the actual V3 RAM gateway in a small WebSocket server. The fixture
owns each stream for the lifetime of the publisher connection. All three
backends use the same test subscriber. Production clients have their own
retry schedules and must be tested separately.

## How do I compare the options?

```sh
# Run the same outage on three fresh services.
bash audit/run.sh smoke all --smokes 3

# Exercise the retention boundary and all 1,000 starting positions.
bash audit/run.sh check all

# Reproduce the published benchmark and memory experiment.
bash audit/run.sh all all --samples 2000 --trials 5 --smokes 3 > /tmp/sf-results.jsonl
bash audit/run.sh footprint all

# Try a longer outage. The separate negative control stays fixed.
bash audit/run.sh smoke streamfront --cut 8 --budget 15

# Check cursor and error handling without Docker or broker packages.
uv run --locked pytest -q audit
```

Choose `streamfront`, `redis`, `nats` or `all` as the second argument.
`--cut` must fit inside `--budget` with enough margin for the next retry.
The positive test expects the missing rows still to fit in RAM. The
`footprint` command samples Linux server RSS when idle and again while
50 writers each hold a full 1,024-row window. Repeat it with fresh servers
to see allocator variation.

The runner builds from an allowlist, uses an internal Docker network and
publishes no ports. It passes no host credentials, mounts or production
addresses. Redis and NATS are disposable single-node processes. Only the
runner image and normal Docker caches remain after a successful run.
Never expose these test servers on a public network.

See the [test sources, limits and measured costs](../docs/replay-audit.md)
and [per-trial measurements](../docs/results/replay-audit.json).
