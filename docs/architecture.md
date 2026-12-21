# Streamfront architecture review

> **Follow-up** — [V3](v3.md) implements the proposed contracts and checks the two-hop counterexample. The measurements below describe the original baseline.

Reviewed source **`d9674d8`** · Python and Rust · Local experiments with synthetic data

**建議採用 Foundation Model 做 LiveHub 嘅訂閱同補數核心。** 最值得共用嘅部分，係每個 consumer 都可以講清楚「我完整處理到邊一筆，知道上游去到邊一筆，依家可唔可以出結果」。跨區 relay 只轉發序號會漏咗第二個問題。實測兩種語言都會將一次補數變成五次決策。呢個係上線前要先解決嘅問題。

## Where the design earns its keep

Imagine a researcher asks for yesterday's entire market while a factor service in Singapore needs three active contracts from Shenzhen. The researcher should be able to repeat a query tomorrow against exactly the same revision. The factor service needs to know within its age budget whether it can still use the last result. Those guarantees require different interfaces.

**Adopt the ordered receiver for the recorder, relay and path-dependent consumers.** Each has a different reason to care about 103–104 going missing. The recorder needs the rows, the relay needs to repair a subscription, and the factor needs the path through both observations. Sharing the recovery rules lets one adversarial trace exercise all three. Local dispatch can skip serialization. The remote driver still owns retries at the socket boundary, queue limits and routing.

**Keep a separate historical service.** A batch-only research pipeline can use sealed files and a query engine directly. A display of independent snapshots may only need a version check and expiry. Adding ordered repair to either by default would buy extra queues and delays without meeting a new requirement.

### The experiment that changes the design

Two receivers start at 102. The upstream receiver buffers 105, 106 and 107, repairs 103–104 and emits one batch. A relay preserves every `EventId` and sends each underlying `StreamEvent` to the second receiver. All records pass the age check. Only the knowledge available to the second receiver changes.

| Delivery to the decision point | State updates | Python evaluations | Rust evaluations |
| --- | --- | --- | --- |
| One receiver, complete repair batch | 103–107 | 107 | 107 |
| Second receiver, relay forwards individual events | 103–107 | **103, 104, 105, 106, 107** | **103, 104, 105, 106, 107** |
| Second receiver, head 107 delivered before those same events | 103–107 | 107 | 107 |

The [existing relay test](../foundation-rs/src/tests.rs) checks identity on an uninterrupted stream. During recovery, `ingest_forwarded(env.event)` drops the envelope's replay classification at the call site. A [wire event](../foundation-rs/src/net_fsm.rs) carries the row alone. When 103 arrives, the downstream receiver sees a contiguous, fresh input and has no evidence of 107. Its local answer is correct. The system has lost information that the relay already had.

**Design consequence.** A transparent relay must preserve the authority's identity *and* the most recent progress it knows about. Carry an epoch-scoped head alongside the batch or each frame, apply it before admitting rows for evaluation, and retain the maximum across retries. Distinguish the head known upstream from the prefix the relay can actually serve. A recovering relay may know 107 while only being able to serve through 102. Hold or route repair requests until the required range is available. Propagate loss of upstream validity and expire it independently at the consumer.

The third row is a controlled experiment. The driver withholds the fetch response while the incoming rows fill the request. An independently transmitted heartbeat can arrive late, disappear, or cause a premature fetch. It cannot enforce this ordering alone. Test dropped and reordered control frames, a second gap, a relay restart and a newer head 109 before approving this protocol.

<details>
<summary>Reproduce the two-hop result in Python from the repository root</summary>

Run with the project's development environment. The recorder logs payloads on update and sequence numbers on evaluation. Test fixtures use small synthetic timestamps.

```python
from foundation_model import (
    AgeBudget,
    Heartbeat,
    WireHeartbeat,
    ConnOpened,
    EventId,
    ProdNetNode,
    RxWire,
    ServerNode,
    SignalProcessor,
    SubAck,
    Tick,
    WireEvent,
)
from foundation_model.test_signal import TOPIC, Recorder, _request, _respond, _wire


def receiver():
    n = ProdNetNode(TOPIC, cursor=EventId(1, TOPIC, 102))
    n.step(Tick(0))
    n.step(ConnOpened(1, 1))
    n.step(RxWire(1, SubAck(1, TOPIC, 102), 2))
    return n


up = receiver()
req = _request(_wire(up, 105))
_wire(up, 106)
_wire(up, 107)
batch = _respond(up, req, 103, 104)
assert up.current_head.seqnum == 107
for announce in (False, True):
    down = receiver()
    relay = ServerNode(1, TOPIC)
    model = Recorder()
    processor = SignalProcessor(model, cursor=EventId(1, TOPIC, 102))
    if announce:
        hb = Heartbeat(1, TOPIC, 107, 1100)
        down.step(RxWire(1, WireHeartbeat(hb), 1100))
    for env in batch.emitted:
        event = relay.ingest_forwarded(env.event)
        now = 1100 + event.id.seqnum
        step = down.step(RxWire(1, WireEvent(event), now))
        processor.on_step(step, down, fresh=lambda e: AgeBudget(200, 0).accepts(e.event.ts_ns, now))
    print(announce, model.updates, model.evaluations)
```

The equivalent Rust probe uses `start`, `live`, `respond` and `Recorder` in [recovery.rs](../foundation-rs/tests/recovery.rs), a second `ProdNetNode` and `SignalProcessor::on_step_if_fresh`. The receiver on each hop has its own connection and cursor.

</details>

## The proposed LiveHub boundary

The diagram describes a deployment target. This repository supplies state machines, examples and test drivers. The regional services, admission controller and publication workflow still need integration.

```text
SZ  source adapter -> durable regional log -> regional LiveHub -> local consumers
                            |                      |
                            v                      | active topics + live repair
                     regional DB                   v
                            |                SGP LiveHub -> UI / factor -> factor topic
                            |                      ^
                            |                      | independent local source
                            |                SGP PriceService -> SGP regional DB
                            |                                         |
                            +----- sealed trading-day exports ---------+
                                                  |
                                     stage, verify, publish revision
                                                  v
                                      SGP central research DB
                                                  |
                                         historical query API
```

| Proposed operation | Authority and result | Failure contract |
| --- | --- | --- |
| `subscribe(dataset, instrument, delivery, resume)` | A catalog resolves the producer. The client receives status, progress, rows and a resumable cursor. | Surface gaps, expiry and rejected capacity. Never silently downgrade an ordered stream. |
| `repair(stream, epoch, range)` | The live service reads retained regional history or a verified cache of it. | If unavailable, fault or explicitly rebootstrap from a compatible snapshot. No research dependency. |
| `history(dataset, instruments, trading_days, revision)` | The central service resolves a published revision and returns it with coverage. | Report unpublished or incomplete days. No hidden intraday fallback or live subscription. |

The API names are illustrative. Today's [TopicKey](../foundation_model/core.py) still includes `origin`, `exchange`, `symbol` and `kind`. Preserve origin internally for identity and lineage. Resolve location in the catalog so a change of route does not change the instrument requested by a user. Introduce opaque stream identifiers and schema versions if a second domain needs them.

### Who owns demand and storage?

1. **Regional ingestion** runs even with zero remote subscriptions. Commit once to a regional replayable log, then give ClickHouse and the WAN sender independent cursors, queues and resource budgets. During a WAN failure, retain locally and let the WAN cursor fall behind. Bound disk use and alarm before retention is exhausted.
2. **The destination hub** authorizes each subscriber, groups compatible requests and opens one remote subscription on the first local reference. Remove it on the last release. Reconcile a versioned desired set on reconnect and expire abandoned references. Share a stream only where identity, permissions, representation and delivery obligations allow it. Per-client queues and cursors remain independent.
3. **The factor engine** consumes ordered inputs and publishes a distinct stream. Give outputs their own epoch and sequence, model version and input IDs. A factor emitted only at 107 need not invent outputs for 103–106. Withdraw or expire its validity when a dependency stalls, even if no new factor is emitted. Pricing, risk, UI and database details belong in adapters.
4. **The EOD publisher** seals a complete partition per authority, dataset and trading day. Record session boundaries, schema, revision, expected ranges, count and content digest. Stage the whole replacement, verify it, then switch a manifest atomically. Pin queries to a revision. Keep the old revision on interruption and retry idempotently. A correction produces a new revision. Block publication on unresolved source gaps. A successful export alone grants no authority to delete regional history.

The [regional example](../examples/derived_consumers.py) fills missing ranges in the same SGP store that receives live rows. [ClickHouse reconciliation](../showcase/clickhouse_store.py) can also repair differing rows in a specified range. Both are valuable for replica repair. Neither publishes an authoritative replacement including removal of extra rows or guarantees a consistent revision to concurrent readers. A local SGP price service and the centralized SGP research store are separate owners.

## Which properties compose?

For one ordered stream in one epoch, let `H` be the greatest head this receiver knows, `C` its verified contiguous cursor from a trusted anchor and `D` its last decision. A consumer with a snapshot at 102 need only fold the suffix.

```text
D <= C <= H
state(C) = fold(update_state, snapshot(k), events[k+1 .. C])
eligible = cursor advanced AND C == H AND model ready AND healthy AND fresh
```

With deterministic updates, the same starting state and immutable, identically ordered rows, splitting the fold across pages preserves its result. This is the useful unification. The decision trace also depends on what each receiver knows **at each step**. In the relay experiment, the two receivers fold identical rows but observe different sequences of `H`. A projection from envelope to row preserves identity and loses decision context. Even a correct receiver cannot see a newer event still in transit.

The [Lean model](../proofs/Recovery.lean) proves cursor bounds, monotonicity, strictly increasing decisions, conditional catch-up, fold chunking and constant-rate backlog results. It takes verification, health and freshness as inputs. The [256 generated cases](../proofs/cases.csv) exercise finite schedules in both implementations. These checks leave source truth, clocks, restart, multi-hop refinement and external side effects as separate obligations.

| Consumer | Minimum contract | Reason |
| --- | --- | --- |
| Regional recorder, trades, price series, book deltas | Ordered from a known anchor, or durable deduplication and explicit coverage before declaring completeness | A missing observation changes history. A delta generally depends on earlier updates. |
| UI showing a self-contained depth image | Latest valid snapshot with expiry | A later complete image supersedes an older one. This does not apply to a delta or a path-dependent factor. |
| Factor using every observation | Ordered state updates, one evaluation at a fresh complete head | During multiple repairs a valid prefix may advance state. The decision stays closed across outstanding gaps. |
| Multi-input factor | Per-input cursors, health, ages and an explicit time alignment rule | The minimum of two healthy statuses says nothing about skew, missing intervals or common event time. |

Have the publisher declare supported semantics, retention, replay scope and snapshot properties. Let subscribers declare requirements. Admit only if an offered contract satisfies them, including any adapter needed to transform the representation. For example, reconstructing deltas into a snapshot requires a verified book builder. A policy flag cannot perform that transformation.

## Review of the implementation

### What to reuse

| Code | What works | Limit of the abstraction |
| --- | --- | --- |
| [Minimal model](../foundation_model/model.py) and [tests](../foundation_model/test_model.py) | Small traces make freeze, repair and second gaps understandable. | The integer model and unbounded history are useful as a reference. Use the bounded network path for a service. |
| [Python core](../foundation_model/core.py), [Rust domain](../foundation-rs/src/domain.rs), [client](../foundation-rs/src/client.rs) and [storage primitives](../foundation-rs/src/sheaf.rs) | Scoped identities, interval coverage and paged retention separate logical position from storage. | A maximum sequence does not establish complete coverage. A synchronous client has different buffering and bootstrap semantics from a network node. |
| [Python FSM](../foundation_model/net_fsm.py), [Rust FSM](../foundation-rs/src/net_fsm.rs) and [simulator](../foundation-rs/src/dst.rs) | Explicit inputs and socket commands let tests drive timeouts, superseded requests, disconnects and delayed traffic deterministically. | An event loop must dispatch commands without blocking intake, deliver ticks during silence, and bound decoded bytes and work. There is no interoperable production wire codec here. |
| [Python signals](../foundation_model/signals.py) and [Rust signals](../foundation-rs/src/signals.rs) | Separate updates from evaluation and check readiness, identity and age at the tail. Replay can reconstruct an EWMA without repricing every row. | Supply a real age predicate. At the sink, recheck identity and age and expire the previous output during silence. A skipped callback cannot withdraw an existing result. |
| [Snapshot store](../showcase/checkpoint.py) and [crash tests](../showcase/test_resilience.py) | SQLite transaction and comparison with the prior snapshot protect local state plus an optional decision record. | Callers supply the state bytes and the head. A transaction cannot fence a second host or deduplicate delivery at an external sink. |
| [Source guard](../showcase/continuity.py), [adapter](../showcase/crypto_adaptor.py) and [pressure test](../acceptance/pressure.py) | The guarded trade path catches missing source IDs before local sequencing. Queue overflow is made visible in the [vendor patch](../patches/aggregator.patch). | Direct `publish_tick` bypasses the guard. Consecutive trade IDs require venue support. Depth normalization can fall back to a single level. Validate expected depth, ordering and snapshot or delta semantics per source. |
| [Strategy example](../showcase/quant_mm.py) and [derived consumers](../examples/derived_consumers.py) | Concrete factors test whether a replay reproduces useful state. | The compatibility `on_envelope` accepts increasing IDs without proving adjacency. `GaloisAsOfLog` matches exact timestamps, keeps unmatched data indefinitely and collapses repeated timestamps. Define a join window, tie-break, watermark and late-data policy. |

### Failure cases and release criteria

The first four findings can change the value of an apparently valid result. Reproduce them before optimizing throughput.

| Priority | Trace or observation at the reviewed commit | Required acceptance condition |
| --- | --- | --- |
| P0 · Relay | The two-hop experiment above produces five decisions while preserving every ID. | For every permutation allowed by the relay protocol, expose all five updates and only the eligible frontier, or hold. Never allow an older decision after learning a later head. |
| P0 · Conflicting content | At 102 receive 105, then live 103 with payload 999. Repair returns 103 with payload 103 plus 104. Both runtimes emit `[999,104,105]` and report healthy. Python `_apply_reply` overwrites rows with pending data. Rust [repair::stage](../foundation-rs/src/repair.rs) takes pending first. | Define canonical immutable fields. Compare overlapping rows and duplicates within replies. Quarantine conflicting IDs before advancing or evaluating. Distinguish transport metadata from source content. |
| P0 · Writer restart | Two fresh Python servers in the same epoch can publish different values under the same first ID. `publish` appends to RAM. Python can restore a persisted maximum, Rust `with_warm_store` attaches a reader without restoring the writer position. | Fence the producer, persist identity and data before exposure, recover a verified prefix or issue a new epoch with explicit bootstrap. Kill the writer before and after each durability and notification boundary. |
| P0 · Consumer restart | Accept sequence 1 at time 10, then sequence 2 at time 5. Both network nodes fault uninterrupted and accept the reversal when reconstructed from the first ID alone. | Bind cursor, last validated timestamp, fold state, model version and known progress to a checkpoint. Revalidate the authoritative head before reopening. Retry output with an idempotency key. |
| P1 · Cold relay | Python memory-backed warm store holds 1–3. A fresh server fetches three rows. Forwarding an old 1 into empty RAM leaves its head at 3 but the same fetch returns just 1. `fetch` assumes RAM is a complete suffix. | Ignore old forwards already verified or merge actual coverage. Cold and warm fetches must agree after duplicate, gap and restart traces. |
| P1 · Bootstrap | Empty subscription acknowledged, first live row 105, no cursor. Python accepts 105 as healthy. Rust requests repair. Explicit `EventId(epoch, topic, 0)` makes Python request repair too. | Name the start policy explicitly. Require an epoch-bound anchor for completeness. Test empty, nonempty and evicted history across both runtimes. |
| P1 · Delivery parity | For unordered input `[1,1]` Python emits twice and Rust once. Rust keeps seen intervals which can grow with persistent holes. | Specify duplicate semantics and retention. Use idempotent sinks. Verify the same golden traces for duplicates, pre-ack traffic, epoch changes and retries. |
| P1 · Shared connection | 64 Python topics, 63 acknowledged. At the default one-second subscription timeout, healthy topics fall from 63 to 0. Both muxes can reconnect a whole session for one topic. | Retry or isolate a failed subscription. Track per-topic progress separately from socket traffic. Test one silent topic beside a hot one and count unrelated interruptions. |
| P1 · Demand lifecycle | Python `register` after connect installs an offline FSM with no subscribe on an ordinary tick. Rust can subscribe an offline topic on tick. Registration alone provides no first/last-subscriber protocol. | Exercise concurrent joins, cancellations, late acknowledgments and reconnect. One compatible WAN stream while demand is positive, zero after the last release. No change in local recording. |
| P1 · Storage mode | [ClickHouseWarmStore](../showcase/clickhouse_store.py) can fall back to process memory when its initial HTTP probe fails. Reclaim checks destination contents, with no distributed lock on later changes. | Require durable backend readiness for the recorder. Test outage, disk full, concurrent corrections and stale acknowledgments against immutable published revisions. |

A current `Healthy` flag means the local protocol reached its live state. Report source completeness, durable cursor, upstream validity and age separately. In particular, transport liveness does not imply that a quiet topic is current.

<details>
<summary>Reproduce content, bootstrap, restart and timeout cases in Python</summary>

Run independently in the same test environment. The first probe prints `HEALTHY (999, 104, 105)`. The clock comparison prints `FAULTED HEALTHY`. The last line counts 63 and then zero healthy topics.

```python
from dataclasses import replace
from foundation_model import (
    ConnOpened,
    EventId,
    FetchReply,
    FetchReplyMsg,
    NetTopicMux,
    Policy,
    ProdNetNode,
    RxWire,
    ServerNode,
    SignalProcessor,
    SubAck,
    Tick,
    TopicKey,
    WireEvent,
)
from foundation_model.test_signal import TOPIC, Recorder, _event, _request, _wire


def start(cursor, policy=Policy.ORDERED):
    n = ProdNetNode(TOPIC, policy, cursor=cursor)
    n.step(Tick(0))
    n.step(ConnOpened(1, 1))
    n.step(RxWire(1, SubAck(1, TOPIC, cursor.seqnum if cursor else 0), 2))
    return n


n = start(EventId(1, TOPIC, 102))
r = _request(_wire(n, 105))
n.step(RxWire(1, WireEvent(replace(_event(103), payload=999)), 206))
reply = FetchReply(r.range, (_event(103), _event(104)))
s = n.step(RxWire(1, FetchReplyMsg(r.req_id, reply), 300))
p = SignalProcessor(Recorder(), cursor=EventId(1, TOPIC, 102))
print("conflict", s.health.name, p.on_step(s, n, fresh=True))

for cursor in (None, EventId(1, TOPIC, 0)):
    s = _wire(start(cursor), 105)
    print("anchored", cursor is not None, s.health.name, len(s.emitted), len(s.socket_cmds))
u = start(None, Policy.UNORDERED)
print("unordered", [len(_wire(u, 1).emitted) for _ in range(2)])

n = start(EventId(1, TOPIC, 0))
_wire(n, 1)
prior = n.current_head
older = RxWire(1, WireEvent(replace(_event(2), ts_ns=5)), 102)
print("clock", n.step(older).health.name, start(prior).step(older).health.name)
a, b = (ServerNode(1, TOPIC).publish(10, v) for v in (7, 8))
print("restart", a.id == b.id, a.payload, b.payload)

m = NetTopicMux()
for i in range(64):
    m.register(replace(TOPIC, symbol=str(i)))
m.step(Tick(0))
m.step(ConnOpened(1, 1))
for i in range(63):
    s = m.step(RxWire(1, SubAck(1, replace(TOPIC, symbol=str(i)), 0), 2))


def healthy(step):
    return sum(h.name == "HEALTHY" for h in step.health_by_topic.values())


print("healthy", healthy(s), healthy(m.step(Tick(1_000_000_001))))
```

</details>

## Can this fit a constrained uplink?

### Size the active set in bytes

For compatible demand sets A, B and C, transmit the union once per destination. If 100 and 200 contracts are both contained in a third request for 300, the union is 300 versus 600 individual subscriptions. At equal rates this halves the live payload. With disjoint sets there is no overlap saving. Use measured encoded rates per contract and actual burst windows, especially near session open and contract roll.

The [Rust benchmark](../foundation-rs/examples/prod_scorecard_bench.rs) selects 2 of 20 symbols at 100 ticks each. Its 90% reduction is **200 versus 2,000 live frames**. Its differential export adds 1,800. A separate full EOD rewrite adds 2,000 instead, making 2,200 total before overhead or compression. This design buys peak-hour headroom and independent research reads. Measure daily bytes separately.

Let `C` be sustainable useful link service after reserves, `r` the live byte rate and `T` an outage in seconds. An ideal lossless fluid queue starts recovery with `rT` bytes. Catch-up while live input continues takes at least `rT / (C - r)` seconds when `C > r`. If `C <= r`, the backlog cannot drain at those rates. A single in-flight fetch of `W` bytes per RTT may impose a lower ceiling on repair throughput.

- At 3 Mbps useful service and 1 Mbps input, a 30 s outage creates 3.75 MB and needs at least 15 s to drain. Retention must cover the outage and repair, with margin for retries and detection.
- An eight-hour export window at 3 Mbps **available to EOD** carries at most 10.8 GB in decimal units. If the compressed full partition exceeds that, change capacity, representation or the delivery window. Rate-limit export I/O and WAN traffic even when the services have separate APIs.

### Measure useful decisions alongside catch-up

The [network lab](../showcase/network_lab.py) was rerun with 400 synthetic 1,000-byte frames at 100 Hz, a 70 ms path RTT, 100 ms freshness budget, 32,000-byte forward queue and 12-row fetches. The blackout covers 500–3,300 ms. Each run reached cursor 400. Drain time starts when publication stops at four seconds.

| Modeled forward rate | Decisions with no blackout | Drain after stop | Decisions with blackout | Drain after stop |
| --- | ---: | ---: | ---: | ---: |
| 5 Mbps | 384 | 37 ms | 33 | 3,053 ms |
| 3 Mbps | 384 | 38 ms | 33 | 3,407 ms |
| 1 Mbps | 383 | 43 ms | 32 | 5,157 ms |
| 0.8 Mbps | 0 | 129 ms | 0 | 5,887 ms |
| 0.48 Mbps | 0 | 8,661 ms | 0 | 8,419 ms |

At 0.8 Mbps the raw frames alone consume the link. Control and startup repair consume additional capacity. Completion after the source stops says little about continuous service. The blackout counts include pre-outage decisions. These are deterministic queue schedules with modeled sizes and a delayed reverse path. Actual wire overhead, congestion control, exchange bursts and shared send queues need field measurement.

At 1,000 ms RTT the built-in small-window schedule reached only 268/400 by cutoff. Increasing chunk size, queue size and timeout together reached 400/400 with **zero** decisions. A 500 ms forward delay already exceeds the 100 ms budget. In that case run the time-critical computation near the source or change the latency requirement. Sending a smaller factor can save bytes, but the remote result still has to cross the link.

<details>
<summary>Reproduce the capacity sweep</summary>

```python
from showcase.network_lab import Link, Simulation

for rate in (625, 375, 125, 100, 60):
    for outage in ((0, 0), (500, 3300)):
        r = Simulation(Link("review", bytes_ms=rate, forward=35, reverse=35, blackout=outage)).run()
        print(
            rate,
            outage[1],
            *(r[k] for k in ("cursor", "decisions", "drain_ms", "dropped_frames", "repair_bytes")),
        )
```

</details>

### Cost of the common interface

One hot Python topic alongside idle registered topics took **6.02, 11.22, 27.63 and 93.29 µs per input** at 1, 16, 64 and 256 topics respectively on the review machine. Python `_build_step` materializes a full health map each time. Rust `overall_health` also scans the registered topics. Only the Python cost was measured. Emit status changes and maintain aggregate counts incrementally before scaling to large universes. Keep per-topic diagnostics available on demand.

A 4,096-event limit on each of 300 topics could still retain 1,228,800 events, about 1.23 GB with 1,000-byte payloads before object overhead. Set aggregate budgets on buffered bytes, concurrent fetches, decoded reply size and subscriber queues. Measure resident memory and dropped or refused work during overload.

<details>
<summary>Reproduce the Python timing method</summary>

CPython 3.14.8 on arm64, median of seven 2,000-input runs. Includes fixture construction and dispatch, excludes network and strategy work. Timing depends on the machine and concurrent load.

```python
from timeit import repeat
from dataclasses import replace
from foundation_model import NetTopicMux, Tick, RxWire, SubAck, ConnOpened, WireEvent
from foundation_model.test_signal import TOPIC, _event
from statistics import median

for count in (1, 16, 64, 256):
    mux = NetTopicMux()
    topics = [TOPIC] + [replace(TOPIC, symbol=str(i)) for i in range(1, count)]
    for t in topics:
        mux.register(t)
    mux.step(Tick(0))
    mux.step(ConnOpened(1, 1))
    for t in topics:
        mux.step(RxWire(1, SubAck(1, t, 0), 2))
    seq = iter(range(1, 20000))

    def once():
        i = next(seq)
        mux.step(RxWire(1, WireEvent(_event(i)), i * 10))

    times = repeat(once, number=2000, repeat=7)
    print(count, round(median(times) * 500, 2))
```

</details>

## Evidence and adoption decision

The offline review used an isolated export of the reviewed commit. The counterexamples above are additional probes, outside the checked-in test counts.

| Check | Observed result | What it establishes |
| --- | --- | --- |
| Python pytest | 64 passed, 2 skipped | Local suites passed. The skipped cases require live ClickHouse HTTP and a second HTTP store. |
| Rust all targets | 31 passed | Library, derived consumers, recovery and strategy example tests passed. |
| [Cross-language verification](../showcase/verify.py) | 6/6 cases, maximum absolute error 7.28e-12 against 1e-8 tolerance | Callback traces and six example outputs agree for the selected recovery cases. |
| [Fault driver](../showcase/verify_faults.py) | 1,000 streams, 80,000 updates, 38,252 evaluations matching clean delivery, 3,193 stale heads suppressed | The single-hop rule survives the sampled disruptions. Staleness is injected by the driver. |
| Network lab | 13 built-in schedules plus the ten runs above | Reveals loss of useful output even when the cursor catches up. |

```sh
unset STREAMFRONT_CAPTURE STREAMFRONT_TEST_PEER REQUIRE_CLICKHOUSE_HTTP
export CLICKHOUSE_URL=""
python -m pytest -q -rs
cargo test --locked --offline --all-targets --manifest-path foundation-rs/Cargo.toml
python -m showcase.verify
python -m showcase.verify_faults
python -m showcase.network_lab
```

Run from the repository root in the development environment with assertions enabled. [V2.1](acceptance-v2.1.md) records a separate integration run. Its [negative controls](../acceptance/check.py) mutate evidence to test the checker. They do not simulate every underlying failure. The [full harness](../acceptance/run.sh) requires external inputs and servers. This review did not rerun it, a live venue, or the Lean compiler. The [Python scorecard](../showcase/evaluate_scorecard.py) and Rust benchmark use different workloads and metric numbering. Compare equivalent traces directly.

### Adoption gates

1. **Shadow a single regional feed.** Compare recovered state against uninterrupted replay after every injected gap and restart. Require zero unexplained source holes, conflicting accepted IDs, stale evaluations or reused identities. Track the durable prefix separately from the received head.
2. **Add a second hop.** Require identical eligible decision IDs under the same authority announcements and age schedule. Include withheld progress, stale health and relay restart. Record time to invalidate, time to first fresh result after recovery and longest interval without a usable result.
3. **Prove isolation under load.** Replay real traffic with a capped link, slow subscribers, churn and EOD export together. Track live, repair and export bytes separately, p99 age, rejected demand, peak queue bytes and regional write lag. Require zero extra lost regional rows when all remote clients disconnect. Set latency and availability thresholds per consumer before testing.
4. **Publish one research day twice.** Interrupt the replacement, correct a row and remove an extra one. Readers must see either complete revision, never a mixture. Verify repeatable queries with the regional live path offline and continued live service with the research store offline.

**Recommendation.** Keep the shared recovery kernel and the independent research API. Start with shadow traffic. The decisive test for expanding Streamfront into a backbone is whether inserting a relay preserves the information a consumer needs to decide safely. The current two-hop counterexample makes that the first protocol change to validate.
