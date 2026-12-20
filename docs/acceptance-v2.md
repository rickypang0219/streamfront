# V2 acceptance report

Archived at `736233f`. The [V2.1 report](acceptance-v2.1.md) supersedes these results and the legacy bare ACK behavior.

**The latest-signal contract passed in Python and Rust. Production release remains blocked.** The unmodified V2 suite passed 48 of 55 rules, up from 20 of 55 in the starting project. These counts describe regression rules, several of which overlap. They do not estimate failure probability.

## The signal check

The measurement uses seven consecutive BTC perpetual five-level books, numbered 101–107 in the test. The first two events establish the starting state. A single request for 103–104 is outstanding while 105, 106 and 107 arrive. The receiver holds three rows and the state cursor stays at 102.

Both [Python](../showcase/recovery.py) and [Rust](../foundation-rs/examples/prod_scorecard_bench.rs) directly instrument the state and evaluation hooks. Warm-up and the separate uninterrupted comparison are excluded from the callback traces.

| Test | Requests | State updates | Evaluated and active in both |
| --- | --- | --- | --- |
| Requested recovery | 103–104 | 103–107 | 107 once |
| 108 arrives during repair | 103–104 | 103–108 | 108 once |
| 106 also missing | 103–104, 106 | 103–107 | 107 once |
| Repeated events and reply | 103–104 | 103–107 | 107 once |
| Heartbeat announces 109 | 103–104, 108–109 | 103–109 | 109 once |
| Latest state too old | 103–104 | 103–107 | None |

The primary case produced a volatility estimate of 1.536579 in both implementations. Each matched its own uninterrupted control. The largest absolute difference across the two languages was 1.78 × 10⁻¹³. The comparison covers imbalance, microprice, volatility, reservation price, bid and ask. A stale input updates volatility without running the strategy.

Run `uv run --locked python -m showcase.verify` from the repository root. It uses deterministic synthetic data by default. With an approved local recording, set `STREAMFRONT_CAPTURE` to the absolute path of the original 230-row fixture. The private recordings, external audit package and raw output logs are excluded from Git. Numerical values vary by fixture.

## Original rules, unchanged

| Group | Passed | Total |
| --- | ---: | ---: |
| Offline stream and relay probes | 20 | 20 |
| Legacy signal probes | 10 | 13 |
| Rust API assertions | 11 | 11 |
| Source, live and storage integration | 7 | 11 |
| **Total** | **48** | **55** |

The 44 offline rules were rerun against the new tree. For the other 11, the source comparison used the original archived exchange reference. New runs exercised the unmodified upstream adaptor, queue overflow, HTTP loopback, two storage instances and restart recovery. The original audit package's `gate_check.py` scored the outputs.

### Three probe mismatches

- `python_decides_only_107` counts rows in the old `on_envelope` diagnostic history. That history includes four suppressed status snapshots. The original controlled fault probe also needs one row per input to compare the full state trajectory. The batch path records five state updates and one evaluation.
- `rust_decides_only_107` unconditionally adds a decision row for every delivered envelope in the probe itself. The new test counts actual calls within the strategy.
- `reference_holds_on_stale_or_pending` expects zero reference decisions over the entire heartbeat case. The old implementation stopped at 107 even after learning about 109. The repaired node requests 108–109 immediately. It stays silent at 107 and evaluates after 109 arrives. The separate stale case remains silent.

The original Python probe passes the stale flag only to its reference calculation. Its call to the legacy adapter omits `fresh`, so its simulated stale input also produces an active 107 in the legacy history. `SignalProcessor.on_step` requires an explicit freshness decision or predicate. In the direct checks both processors made zero evaluations for stale input.

The six direct callback checks are reported independently. Separate unit tests cover delayed live packets filling the gap without an RPC reply, and an age budget expiring during the state updates. The original results above retain all three failures.

### Four integration risks

| Rule | Observation and operational boundary |
| --- | --- |
| `fixture_continuous_aggregate_ids` | The archived input has 150 trades over a range of 187 aggregate IDs. There are 37 missing IDs. The raw file has been left unchanged. |
| `vendor_loss_visible_downstream` | A 10,000-item upstream queue dropped three synthetic trades. The vendor stream supplied no retained trade IDs. Resequencing downstream hid the loss. Require source identity and loss notifications before relying on completeness. |
| `http_reclaim_refuses_false_ack` | The legacy `reclaim_verified` trusts the supplied assertion. It removed 12 rows while the destination lacked 1–4. The new `reclaim_after_verification` checks destination coverage and content first. The two-server regression test verified zero deletions for an incomplete destination. |
| `content_conflict_reconciled` | The legacy interval-only copy left one changed payload. The new `reconcile_from` repaired the conflicting row and verified it by reading it back. A second pass copied zero. |

The new [replication tests](../showcase/test_replication.py) exercise immutable source ranges and independent stores. They do not establish transactional cross-region durability. The low-level trusted path is retained for compatibility. Do not pass untrusted acknowledgements to it.

## Supporting runs

- The original Python controlled fault test converged in 1,000 of 1,000 seeds, with 80,000 ordered events and zero active quotes before the end of a batch. Rust's release benchmark passed 500 of 500 seeds. Each harness has its own fault schedule.
- Run `uv run --locked python -m showcase.verify_faults` for a separate check of the Python strategy callbacks. Over 1,000 seeds it applied 80,000 books, including 10,440 multi-row batches. Every one of the 38,252 evaluated quotes matched the uninterrupted control. It suppressed 3,193 complete heads marked stale by the test and ignored all 43,332 resubmitted batches. The test marks a head stale when `(sequence + seed) % 13 == 0` to exercise the guard reproducibly. This rule has no trading significance.
- The 60-second public feed check received 1,223 trades and 492 top-of-book records. All 1,715 matched the local ClickHouse readback. The live test uses a single level. The five-level factor test uses the archived books.
- Restarting a disposable ClickHouse instance and constructing a fresh server restored 80 rows. Publishing in the same epoch allocated 81, with no overwritten original IDs.
- The V2-compatible legacy observations retain per-event history. The primary signal processor holds one cursor plus strategy state. The caller is responsible for bounding any downstream queues and retained outputs. With 20,000 rows written in 40 HTTP batches, the batch consumer retained zero history rows. `tracemalloc` measured about 26 KB of retained Python allocations at the final checkpoint, compared with 8.2 MB with the legacy history. These measurements exclude native allocations and database memory.
- The legacy metric name `M6_zero_ns_quote_pull` remains for compatibility. The check establishes a synchronous withdrawal transition. It provides no measurement of exchange cancellation latency.

The tests exercise logical ordering and decision gating. They do not certify a WAN latency budget, exchange recovery protocol, strategy profitability, order execution or live trading safety.

[Return to the project README](../README.md)
