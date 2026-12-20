# V2.1 acceptance

**55/55 regression rules passed.** The [baseline](acceptance-v2.md) remains 48/55 at `736233f`. Running its original offline evaluator against this revision still yields 41/44. The [three criteria changes](../patches/gate_check.py.patch) and updated integration drivers are explicit. [Machine-readable results](results/gates.json) cover 20 offline, 13 signal, 11 Rust and 11 integration rules. [Seven negative controls](results/controls.json) each changed one evidence field or object in a temporary copy. Each caused exactly its intended rule to fail. The [production analysis](production.md) describes the separate safety and availability limits.

## Seven differences

| Previous failure | Evidence for this revision |
| --- | --- |
| Python decides only 107 | Count actual callback invocations. State stays at 102 while collecting 105–107. Updates are 103–107 and evaluations are [107]. |
| Rust decides only 107 | Same measured sequence in Rust. Counting diagnostic rows had treated historical folds as decisions. |
| Pending or stale | A heartbeat for 109 blocks 107 and triggers 108–109 repair. Both implementations evaluate once at 109 after repair. The stale case has zero evaluations and zero active quotes. |
| Incomplete trade interval | [Reconstruct](../acceptance/restore.py) 37 missing IDs from the archived exchange response, checking each overlapping payload. Replay a distinct 187-trade, 80-depth artifact through HTTP and recovery. All 267 match. Original capture and archived reference stay unchanged. The [statistics fix](../patches/source_check.py.patch) reports undefined VWAP for an empty missing set. |
| Silent upstream loss | The [vendor patch](../patches/aggregator.patch) preserves source IDs and invalidates a full queue. [Pressure test](../acceptance/pressure.py) offered 10,004 events. One was consumed, 10,003 discarded, the terminal notice counted 10,001 at overflow and the socket closed with 1013. The guard latched FAULTED. A separate anchored replay of a synthetic source log recovered through 10,004 with one evaluation. |
| False ACK | An ACK for 12 while rows 1–4 were missing removed zero rows, both bare and with a destination. The HTTP alias test also refuses the same table through another hostname. A fresh reader after full verified deletion preserves the sequence. |
| Different payload at an existing ID | The [two-server driver](../patches/two_servers.py.patch) uses the store's content comparison. It repaired exactly one wrong row and zero on repeat. The interrupted copy required exactly 15 rows. Reclamation requires verified content and an independent table. |

The other 52 rule predicates are unchanged. The drivers now use the corrected source, guarded adaptor and verified storage API. The original 230-row input still drives the six callback scenarios. Only the repaired copy qualifies for the new consecutive-ID check. A missing or conflicting authoritative response aborts reconstruction. Recovered receipt times reflect backfill time. Source IDs and event times are preserved.

## Integration evidence

Three separate 60-second public BTC/USDT perpetual samples used the patched aggregator, a loopback WebSocket subscriber, local factor computation and disposable ClickHouse. The [live driver](../patches/live_check.py.patch) anchors at the first trade seen in each sample. This tests internal continuity after that point. No claim covers trades missed before connection, depth-delta continuity or automatic exchange recovery.

| Sample | Trades | L1 depth | Equal rows / received | p99 receipt to factor ms | p99 receipt to HTTP response ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| [1](results/live-1.json) | 2298 | 553 | 2851 / 2851 | 0.842208 | 290.194375 |
| [2](results/live-2.json) | 1138 | 522 | 1660 / 1660 | 0.651000 | 286.955208 |
| [3](results/live-3.json) | 2853 | 548 | 3401 / 3401 | 0.764292 | 315.598000 |

All 7,912 received rows matched. The factor and insertion paths use different populations. Insertion includes batching with a 250 ms flush timer. These times exclude venue-to-subscriber delay. A real ClickHouse container restart recovered 80 rows and continued at 81 with no replacements. The replication and restart probes use fixed archived input. Live data does not enter the repository.

Python passed 66 tests with both HTTP services. Rust passed 31 across all targets. [1,000 simulated streams](results/faults.json) applied 80,000 updates, matched 38,252 uninterrupted evaluations, suppressed 3,193 stale heads and ignored 43,332 duplicate batches. [Lean axiom output](results/lean.txt) covers seven properties. The two implementations also check 256 generated examples each. These additional checks are separate from the 55.

## Rerun

Public checks use the [README](../README.md#reproduce-the-resilience-checks) and synthetic inputs. Full reproduction requires the original trusted private V2 bundle, a local [aggregator](https://github.com/rickypang0219/crypto_market_aggregator) checkout containing `659bcb44d77a204db0872be540955375811bee93`, uv with Python 3.14, Cargo, Lean 4.19.0, Git, patch, shasum, curl, Docker and access to the public market feed. Run from the project root.

```sh
uv sync --locked --python 3.14
cargo test --locked --all-targets --manifest-path foundation-rs/Cargo.toml
bash acceptance/run.sh "$V2_AUDIT" "$AGGREGATOR_CHECKOUT"
```

[The runner](../acceptance/run.sh) checks the pinned manifest, runs the unmodified offline suite, stages patches in a temporary directory, starts two loopback-only ClickHouse 24.12 containers and removes them on exit. The printed private directory retains captures, test outputs and temporary builds. Keep it out of Git. For an offline regrade of an existing private directory containing the patched evaluator, run the following with the absolute project root in `ROOT`.

```sh
cd "$PRIVATE_RESULTS"
python3 gate_check.py . --with-recorded-integration
python3 "$ROOT/acceptance/check.py"
```

Regrading checks the recorded evidence only. For deployment, apply the aggregator patch to a pinned build and use the continuity guard with an independently verified resume anchor. The upstream repository is unchanged. No component places orders.
