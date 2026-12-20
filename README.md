# Streamfront

Streamfront is a Python and Rust streaming kernel for strategies that need **every input to rebuild state and only the newest complete input to make a decision**. It separates socket commands, ordered delivery and strategy evaluation. The Python import is `foundation_model` and the Rust crate is `foundation-rs`.

補數期間繼續收行情。補齊後按序更新狀態，追到最新而且資料仍然新鮮，先計一次 signal。唔需要等下一筆。

**[V2.1 acceptance](docs/acceptance-v2.1.md) · 55/55 regression checks · 7/7 injected regressions detected.** The [engineering report](docs/production.md) maps network and crash assumptions to tests, measured failure limits and Lean proofs. Release to live trading remains blocked.

## One missing range, one decision

Suppose the consumer has applied 101 and 102. It sees 105 before 103 and 104.

| Arrival | Receiver | State cursor | Calls to `evaluate_signal` during recovery |
| --- | --- | --- | --- |
| 105 | Buffer 105 and request 103–104 | 102 | None |
| 106, 107 | Keep collecting both events | 102 | None |
| Reply 103–104 | Validate identities and timestamps, then deliver 103–107 in sequence | 107 | 107 once |
| Duplicate reply | Ignore it | 107 | None |

```text
state_107 = fold(update_state, state_102, [103, 104, 105, 106, 107])
signal    = evaluate_signal(state_107, as_of=107)
```

The fold preserves the path taken by an EWMA or a reconstructed order book. It also avoids applying 101 and 102 twice. The pricing model runs only after the fold. A decision can be a hold. There is no order submission in this repository.

- If delayed live events 103 and 104 fill the gap themselves, resume immediately and ignore the later reply.
- If 108 is already buffered, evaluate 108.
- If 106 is also missing, request it and keep the signal closed across both repairs.
- If a heartbeat announces 109, fetch through 109 before evaluating. A delayed lower heartbeat cannot reduce the target.
- If `fresh=False`, update the state and skip evaluation. A duplicate, a heartbeat or a health change alone cannot reactivate a prior quote.

## Run the example

Use Python 3.12 or later and a Rust toolchain with Cargo and edition 2024 support. The two runtimes use only their standard libraries. The locked development tools include pytest, Ruff and Pyrefly.

```sh
uv sync --locked
uv run --locked python -m showcase.verify
uv run --locked python -m showcase.verify_faults
uv run --locked pytest -q
cargo test --locked --all-targets --manifest-path foundation-rs/Cargo.toml
```

[`showcase.verify`](showcase/verify.py) runs six scenarios in both languages. It records the two callbacks independently, compares each recovered quote with uninterrupted input, and checks cross-language values within an absolute tolerance of `1e-8`. It exits unsuccessfully on a failed assertion. Run with assertions enabled.

[`showcase.verify_faults`](showcase/verify_faults.py) also drives 1,000 Python streams through loss, reordering and disconnects. It expires selected inputs and submits every emitted batch twice. It checks the number of strategy calls and compares each fresh result with uninterrupted delivery. Both verification commands write JSON to standard output.

The default fixture is [synthetic](showcase/data/btc_perps_synthetic.jsonl). Rebuild it with `uv run python -m showcase.generate_fixture`. To run the same checks on a local capture with 80 depth records and 150 trades in the [adaptor format](showcase/crypto_adaptor.py), set `STREAMFRONT_CAPTURE` to its absolute JSONL path. Keep raw recordings outside Git.

```sh
uv run python -m showcase.recovery
cargo run --locked --manifest-path foundation-rs/Cargo.toml --example prod_scorecard_bench -- --recovery
```

## Reproduce the resilience checks

```sh
uv run --locked python -m showcase.network_lab
sh proofs/check.sh
```

The link simulator runs the Python receiver on 14 deterministic schedules. [Lean 4.19.0](proofs/lean-toolchain) checks the abstract machine and regenerates the [256 cases](proofs/cases.csv) exercised by both language test suites. Use elan or set `LEAN` to the absolute path of the compiler. The tests use the committed cases even without Lean. [Full integration instructions](docs/acceptance-v2.1.md#rerun) also cover the private V2 inputs and two local servers.

## Integrate a strategy

Use one ordered subscription and one processor per topic and epoch. Dispatch every socket command, including repair requests. Continue feeding incoming frames and timer ticks while a request is in flight. The kernel does no socket I/O. Waiting synchronously for the reply in the receive loop would block collection.

```python
from foundation_model import GapReason, SignalProcessor
from showcase import MicrostructureMMEngine

engine = MicrostructureMMEngine(initial_inventory=0.25)
processor = SignalProcessor(engine)

# In the event loop, after initializing the ordered node and its transport
step = node.step(network_input)
dispatch(step.socket_cmds)
if step.gap is not None and step.gap.reason is GapReason.EPOCH_ROLLOVER:
    processor = SignalProcessor(MicrostructureMMEngine(initial_inventory=0.25))
decision = processor.on_step(step, node, fresh=is_fresh)
if decision is not None and decision.as_of == node.current_head:
    record(decision)
```

The application supplies the clock, freshness policy, dispatcher and output sink. `is_fresh(tail)` reads the clock **after** the last state update. Compare timestamps from the same time domain and reject negative age or age over the strategy’s budget. A Boolean `fresh` is also accepted for fixed inputs such as deterministic replay. [Python's runnable driver](showcase/recovery.py) demonstrates the full handshake, requests, responses and checks. The [Rust equivalent](foundation-rs/examples/prod_scorecard_bench.rs) uses `processor.on_step(&step, &node, fresh)` for replay. For a live clock use `processor.on_step_if_fresh(&step, &node, is_fresh)`. Both return `Result<Option<Signal>, SignalError>`.

| Hook | Responsibility |
| --- | --- |
| `update_state(env) -> bool` | Advance rolling state once per new ordered record. Return whether the resulting state is usable. Keep external effects out of this hook. |
| `evaluate_signal(env)` | Read the completed state and compute a decision tagged with its input identity. |
| `SignalProcessor.on_step` | Reject a skipped state update, ignore repeated rows and check the batch tail against the healthy node's current head. |
| `on_health_change` in the example | Permit withdrawal separately from strategy evaluation. Returning to healthy cannot price an old book. |

For live data, supply a freshness policy to the processor. The legacy Python `on_envelope` method defaults to `fresh=True`, assumes its input is ordered and retains every diagnostic observation. It cannot see a newer head on the network node.

A processor should be initialized with state matching its cursor. Prefer `EventId(epoch, topic, seqnum)` when restoring Python subscriptions and `ProdNetNode::with_cursor` in Rust. Use an explicit zero cursor to require sequence 1 from startup. Without a cursor an ordered subscription also replays its epoch from sequence 1, so path-dependent state is complete. Pass `from_head=True` (Rust `ProdNetNode::starting_at_head`) to start at the head in the subscription acknowledgement instead. A live consumer of snapshot feeds can use `Policy.LATEST_ONLY`, which never fetches history. A sequence number alone cannot establish a valid prior state.

A newer epoch in a subscription acknowledgement is a rollover. An older one faults the topic. The node drops pending rows, reports `GapReason.EPOCH_ROLLOVER` and resynchronizes in the new epoch, so the application only has to build a fresh model and processor, as above. A collector should call `fresh_epoch()` (Rust `Epoch::fresh()`) at every process start unless it persists each row before sending it live. Resuming an epoch after a crash can reuse sequence numbers that subscribers have already applied. Epochs must increase, and each one becomes a new ClickHouse partition, so alert on a collector that restarts in a loop.

For an asynchronous sink, recheck identity **and age** immediately before committing a decision. Serialize the check with submission if a newer observation can arrive concurrently. The guarantee covers the input known to the node when it makes a decision. [AgeBudget](foundation_model/signals.py) in Python and [Rust](foundation-rs/src/signals.rs) checks both bounds of clock uncertainty. Call `current` again on silence or before an effect. Use a watchdog for withdrawal.

Three opt-in components cover different failure boundaries.

- [ContinuousTrades](showcase/continuity.py) verifies a consecutive numeric exchange ID before allocating a delivery sequence. Provide a trusted next ID per stream. Quarantine on a gap and resume from independent evidence. The basic publisher alone cannot detect upstream loss. [Aggregator patch](patches/aggregator.patch) carries IDs and closes an overloaded session.
- [Checkpoints](showcase/checkpoint.py) atomically commits a serialized strategy snapshot, cursor and optional local decision in SQLite. Use one database per model version. Restore the same cursor into both node and processor. External orders need their own idempotency and writer fencing.
- For an immutable window use `destination.reconcile_from(source, request, ingested_ns=version)` then `source.reclaim_verified(ack, destination=destination)`. **A bare ACK now returns zero**. Both calls compare per-chunk digests computed inside each store and read rows only for chunks that differ. A configured ClickHouse endpoint that cannot be reached raises `ClickHouseUnavailableError` instead of silently using memory. See [replication assumptions](docs/global_streaming_egress.md).

## Storage and measurements

The example computes volume imbalance, microprice, EWMA volatility and an illustrative inventory-adjusted quote. The [Python store](showcase/clickhouse_store.py) supports ClickHouse over HTTP. The Rust benchmark uses an in-memory store with the same broad role.

```sh
uv run python -m showcase.evaluate_scorecard
cargo run --locked --release --manifest-path foundation-rs/Cargo.toml --example prod_scorecard_bench
uv run ruff check .
uv run ruff format --check .
uv run pyrefly check
cargo clippy --locked --manifest-path foundation-rs/Cargo.toml --all-targets -- -D warnings
```

By default the Python tests use memory and skip the HTTP-only test. Use the included isolated service for HTTP tests. The test suite and scorecard truncate their test tables. Only point them at a disposable database.

```sh
docker compose up -d --wait clickhouse
docker compose run --build --rm showcase
docker compose down
```

With the standalone Compose executable, use `docker-compose` in place of `docker compose`. To test replication across two dedicated servers, set `CLICKHOUSE_URL` and `STREAMFRONT_TEST_PEER` to distinct disposable endpoints and `REQUIRE_CLICKHOUSE_HTTP=1`, then run pytest.

Compare the [V2 baseline](docs/acceptance-v2.md) and [V2.1 results](docs/acceptance-v2.1.md). The [protocol notes](foundation_model/README.md) cover bounded recovery, readiness and failure handling. The [regional relay](docs/global_streaming_egress.md), [market data architecture](docs/bloomberg_reverse_engineering.md) and [functional design](docs/fp_category_theory_in_prod.md) notes explain the design choices.
