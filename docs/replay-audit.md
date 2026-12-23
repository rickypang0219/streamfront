# Should we run a broker to recover five seconds of missing data?

**Keep Streamfront's bounded RAM replay for one publisher and short link
failures.** Redis Streams is the first alternative to test if the log must
outlive the publisher. Evaluate JetStream if several independent consumers
need broker-managed acknowledgements and redelivery. This experiment covers
a live publisher and a disconnected reader. It gives no evidence of durable
recovery after a broker or host crash.

A reader has applied 102. Ten more rows arrive while the reader is offline.
Once the link works, the reader must apply 103 through 112 in order. Only then
does the test send 113. A backend that silently starts at 104 fails even if
it has the freshest price.

[Run the experiment](../audit/README.md) · [Raw measurements](results/replay-audit.json)
· [Base revision](https://github.com/rickypang0219/streamfront/tree/b8c7e567a85e43dc51051792cc59b151096e5d11)

## What did we actually test?

All three options sit behind the same four operations. Open a stream, append
a row, read the current head and fetch a range. Each stream has one writer,
one epoch, a 1-based sequence and a limit of 1,024 records. Each record has
a 16-byte epoch and sequence header and a 500-byte synthetic body. Reads
use at most 64 rows per request. The cursor is the last successfully applied row.

| Backend | What runs in the server container | Read after reconnect |
| --- | --- | --- |
| [Streamfront](../audit/streamfront.py) | V3 `RamGateway` behind a small test WebSocket server | `fetch` from the next sequence |
| [Redis Streams](../audit/redis_streams.py) | Redis 7.4.12 with persistence off, one key per stream, [exact MAXLEN and explicit IDs](https://redis.io/docs/latest/commands/xadd/) | [XRANGE](https://redis.io/docs/latest/commands/xrange/) from `next-0` |
| [NATS JetStream](../audit/jetstream.py) | NATS 2.11.17 with one memory stream per lane and expected last sequence on publish | Recreate an [ephemeral pull consumer](https://docs.nats.io/nats-concepts/jetstream/consumers) at the next sequence with no broker ACKs |

The [common reader](../audit/subscriber.py) polls the head every 10 ms in
the smoke test. It owns retries and the applied cursor. It can recover even
when there is no tick after reconnect. A range read checks every header
before exposing each record. The test exercises the existing Streamfront
**gateway**. The WebSocket adapter and reader are fixtures. The production
client, V3 signal processor, Rust implementation, Redis consumer groups and
durable NATS consumers are outside this comparison.

## What failed when we removed the safeguards?

| Probe | Streamfront | Redis | JetStream |
| --- | --- | --- | --- |
| Bypass the shared writer and append 1 then 3 | Rejects 3 | Accepts 3 | Rejects 3 with expected last sequence set |
| Ask for 1–64 after 1 was evicted | Refuses | Starts at 2 | Starts at 2 |
| Run the checked reader on that stale cursor | Gap | Gap | Gap |
| Publish 1,025 records | Keeps 2–1,025 | Keeps 2–1,025 | Keeps 2–1,025 |
| All 1,000 start positions, 500,500 byte-for-byte comparisons per backend | Pass | Pass | Pass |

A monotone ID can still skip a number. A successful range request can still
omit its first row. Moving storage into a service leaves the application
responsible for the epoch, continuity, cursor and decision to accept a
baseline. Never substitute the first available record for the first requested
record without telling the caller.

## Does the subscriber recover?

The proxy aborts the socket at 102 and refuses new connections for at least
five seconds. A second reader verifies all ten publications. Each backend
ran three positive trials and a separate 5.5 second outage with a 5 second
budget. The positive trials allow 15 seconds from the first detected failure.
After the initial 50 ms, delays double up to 500 ms.

| Backend | Recovered | Missing / duplicated / reordered | Time from link restoration to 112, median (range) | Short budget |
| --- | ---: | --- | ---: | --- |
| Streamfront | 3/3 | 0 / 0 / 0 | 381 ms (365–382) | Gap at 102 |
| Redis | 3/3 | 0 / 0 / 0 | 360 ms (347–378) | Gap at 102 |
| JetStream | 3/3 | 0 / 0 / 0 | 372 ms (366–377) | Gap at 102 |

The retry schedule dominates this timing. A five-second retry budget leaves
no room to reconnect after a five-second outage. A separate attempt limit
can end retries even earlier. Nine successful trials cannot establish a
production failure probability.

## How fast was it?

Docker on Linux arm64, Python 3.14.11, `websockets` 15.0.1, `redis` 6.4.0
and `nats-py` 2.17.0. The runner rotates the backend order across five trials.
Each trial warms up with two messages per stream and then times 2,000
sequential publish-ACK plus known-sequence read cycles **in total** for
each scenario. At 50 streams it rotates through 50 pairs of sockets, one
operation at a time. The separate append test waits for each ACK after 100
warmups. The replay timer includes a cold reader's first range request,
paging and byte verification. Reported values are medians of the five
trial statistics. No disk durability, replication, TLS or compression.

| Backend | 1 stream p50 / p99 (µs) | 50 streams p50 / p99 (µs) | Serial append ACKs/s | Replay 1,024 rows |
| --- | ---: | ---: | ---: | ---: |
| Streamfront | 213 / 271 | 213 / 238 | 8,924 | 3.36 ms |
| Redis | 189 / 213 | 188 / 207 | 11,847 | 10.72 ms |
| JetStream | 249 / 305 | 262 / 344 | 8,271 | 19.58 ms |

Redis saved about 32 µs at p99 in the 50-stream case. Streamfront replayed
the same suffix in about one third of Redis's time. The Streamfront shim
packs rows into a single binary reply per page. JetStream also pays for
consumer creation on cold replay. These numbers include Python clients,
framing and the local Docker network. They measure this access pattern.
They say little about maximum pipelined throughput, a WAN, a push
subscription, concurrent fan-out or a full trading day.

## How much RAM and bandwidth should we reserve?

Fifty full windows hold 51,200 rows or 25.20 MiB of application bytes.
We sampled Linux `VmRSS` on PID 1 in each fresh server container with no
clients and again with 50 publishers holding full windows. Each column
uses the median of three runs. The delta includes connection and allocator
costs. Client memory, Docker overhead and the rest of the application
need separate budgets.

| Backend | Idle MiB | Full MiB | Added MiB |
| --- | ---: | ---: | ---: |
| Streamfront | 32.23 | 75.71 | 43.48 |
| Redis | 13.98 | 42.89 | 28.91 |
| JetStream | 14.51 | 89.30 | 74.79 |

At two updates/s, 1,024 rows buy about **512 seconds** per stream. At 200/s
they buy **5.12 seconds**. A five-second outage then leaves only 120 ms before
eviction, less than the observed reconnect delays. Size each window from
the busiest measured interval, including detection, retries and drain time.
Use a hard aggregate byte limit as well as a per-stream cap.

For a 5 Mbit/s link, 50 × 2 × 516 × 8 uses 0.413 Mbit/s before framing.
A five-second backlog is 258,000 bytes. Even a perfect link needs at least
0.45 seconds to drain it while live traffic continues. For backlog `B` in
bits, capacity `C` and live rate `r` in bits/s, the lower bound is
`B / (C - r)` when `r < C`. If live arrivals exhaust capacity, no finite
retry deadline can fix that. Field measurements are still needed on the WAN.

## How much code and work would change?

The isolated prototype changes one [adapter](../audit/common.py) behind
the same reader. Counts include type declarations and docstrings, excluding
blank and comment-only lines. The common code is `common.py` (83) plus
`subscriber.py` (58). The adapter counts include test-server code on the
Streamfront side and client integration only for the other two.

| Choice | Adapter lines | Common lines reused | Extra broker services vs embedded RAM | Single cached Docker check |
| --- | ---: | ---: | ---: | ---: |
| Streamfront | 108 | 141 | 0 | 4 s |
| Redis | 39 | 141 | 1 | 6 s |
| JetStream | 85 | 141 | 1 | 10 s |

In this harness, **141 of 249 lines (57%)** of the Streamfront data path
stay in place. Redis replaces the other 108 with 39, a net saving of 69
lines. JetStream saves 23. The same conformance, smoke and benchmark
functions run without edits. The Docker check column is a single wall-clock
measurement of `bash audit/run.sh check BACKEND` including setup and
teardown. It varies with the host and cache.

Do not extrapolate 43% to the repository. The real service already owns
a WebSocket endpoint. Replacing a test server with an external broker
moves work into deployment, monitoring and upgrades. Only seven commits
were available at the base revision, far too few to infer annual upkeep.

### What would a switch cost in engineering time?

Use the following **planning scenario** to decide whether to start a pilot.
These are explicit estimates. Nobody performed a production migration.
Compare incremental work from today's embedded deployment.

| Option | One-off switch | Annual maintenance | First year |
| --- | ---: | ---: | ---: |
| Keep embedded replay | 0 h | 16 h | 16 h |
| Redis | 16–32 h | 24–32 h | 40–64 h |
| JetStream | 20–40 h | 28–36 h | 48–76 h |

- Allow 4–8 hours each for service setup and access, stream mapping and
  rollover, failure handling and metrics, and a shadow run with rollback.
  Budget one more block for JetStream consumer lifecycle and cleanup.
- All options include 2 hours per quarter to review failures and rerun tests.
  Add 2 hours per quarter to maintain the embedded gateway. For a new broker,
  replace that work with 2–4 hours per quarter for upgrades and monitoring
  plus two 4-hour recovery drills per year. Allow another hour per quarter
  for JetStream consumer lifecycle checks.
- This assumes a single regional instance. Exclude infrastructure fees,
  on-call incidents, high availability and migration of historical data.
  A team already operating a shared broker can subtract the service work.
  At these assumptions Redis needs to save **24–48 hours in year one**
  to break even. Reprice these blocks with actual team hours before buying.

## Which code should survive?

1. **Keep** `EventId`, epoch checks and the applied cursor. The native
   probes show exactly where an unverified read loses a record. Keep
   separate live and repair budgets in [gateway.py](../foundation_model/v3/gateway.py).
   A broker cannot choose which downstream result remains safe during a gap.
2. **Reuse** supported clients for connections, range reads and retention
   if moving to a broker. Replace only the backing log. Retain the
   validity rules in [receiver.py](../foundation_model/v3/receiver.py)
   and the caller's rule for an uncertain database commit. The audit
   subscriber is a test harness. Keep it out of the production hot path.
3. **Retire the stale optional extractor check** in
   [acceptance/vicuna.py](../acceptance/vicuna.py) for a snapshot-only
   integration. Its seven inferred trades test a different contract.
   Replace the linked command in [v3.md](v3.md) with a snapshot-count
   check at the same time. This audit leaves the old example intact.
4. **Avoid deleting an active log class yet.** [PagedLog](../foundation_model/model.py)
   retains all history. [BoundedPagedLog](../foundation_model/core.py)
   evicts whole pages. With 4 × 256 slots its 1,025th insert leaves
   257–1,025 (769 rows). V3 keeps 2–1,025. Both older classes have current
   callers and tests. Move consumers to an explicit retention contract,
   then remove the redundant implementation. With an external broker,
   drop the duplicate RAM copy only after checking its failure isolation.

Before changing a live system, shadow one instrument on the intended
machine. Record the last applied cursor, oldest retained ID, active retry
budget and time to catch up. Compare a forced disconnect, a stalled socket,
an upstream epoch change and a process restart. Require a visible gap
when coverage cannot be established. Verify the real writer's acknowledgements
separately. The current results make no exactly-once database claim.

## Where did the checks come from?

These are executable adaptations of named upstream test cases. No Kafka
or RabbitMQ server was run. The application intentionally requires a
contiguous prefix, so some upstream behaviors would be unsafe here.
[The checks](../audit/conformance.py) use each backend's actual network
client and the same expected bytes.

| Source case | What we checked | Interpretation |
| --- | --- | --- |
| [Kafka 4.2.0 LogSegmentTest](https://github.com/apache/kafka/blob/4.2.0/storage/src/test/java/org/apache/kafka/storage/internals/log/LogSegmentTest.java#L164-L227) · empty, before first, after last, from gap | Empty head and empty suffix at tail, stale prefix and sparse sequences | Empty suffix is an application no-op. Later rows cannot fill a missing prefix. |
| [Kafka MockConsumerTest](https://github.com/apache/kafka/blob/4.2.0/clients/src/test/java/org/apache/kafka/clients/consumer/MockConsumerTest.java#L107-L119) · endOffsetsShouldBeIdempotent | Poll three times at 10, then at 11 | Stable last sequence with a one-based cursor |
| [Kafka ProducerStateManagerTest](https://github.com/apache/kafka/blob/4.2.0/storage/src/test/java/org/apache/kafka/storage/internals/log/ProducerStateManagerTest.java#L98-L116) and [epoch bump](https://github.com/apache/kafka/blob/4.2.0/storage/src/test/java/org/apache/kafka/storage/internals/log/ProducerStateManagerTest.java#L1203-L1241) | Reject bad baseline, duplicate, jump and wrong epoch in the publisher | Single-writer guard only. No transactional fencing or producer election. |
| [RabbitMQ 4.2.0 consume_offset](https://github.com/rabbitmq/rabbitmq-server/blob/v4.2.0/deps/rabbit/test/rabbit_stream_queue_SUITE.erl#L1020-L1053) | 1,000 messages with 500-byte bodies, every start offset 0–999 | Each suffix checked through its last byte |
| [consume_from_next](https://github.com/rabbitmq/rabbitmq-server/blob/v4.2.0/deps/rabbit/test/rabbit_stream_queue_SUITE.erl#L1637-L1686) and [basic_cancel](https://github.com/rabbitmq/rabbitmq-server/blob/v4.2.0/deps/rabbit/test/rabbit_stream_queue_SUITE.erl#L1162-L1188) | Start after 100, read 101–200, close one reader and continue with another | Independent reader lifecycle |
| [RabbitMQ queue length limits](https://github.com/rabbitmq/rabbitmq-server/blob/v4.2.0/deps/rabbit/test/queue_length_limits_SUITE.erl#L170-L227) · drop head and reject publish | All accept row 1,025 and drop row 1 | Only drop-head mode is configured. Reject-publish is a different policy and gets no pass credit. |
