# How far can the receiver fall behind?

## Goal

Reconstruct the same state as uninterrupted delivery, act only at a fresh complete head and preserve enough evidence for another region to recover.

## Requirements and fundamentals

Owners below are proposed component responsibilities. The numerical link settings are experiments. Production owners must set their budgets from a strategy's actual usable horizon, traffic and recovery contract.

| Owner | Basis | Required property and measurement |
| --- | --- | --- |
| Source adaptor | Hard constraint | In a consecutive ID space, zero unexplained gaps before local sequencing. Count source duplicates, conflicts, unknown anchors and quarantines separately. |
| Strategy | Hard constraint | Zero evaluations below the known head, on invalid state or outside the age budget. Check callback counts and recovered state against uninterrupted input. |
| Clock service | Law | For measured age a, error bound u and budget D, require 0 ≤ a − u and a + u ≤ D. If 2u > D no candidate qualifies. |
| Regional relay | Law | Backlog in bytes evolves as max(0, previous + arrivals − service). A persistent deficit requires more capacity or less traffic. |
| Storage writer | Hard constraint | Zero acknowledged prefix deletions with absent or different destination content. Count divergent records, bytes verified, repairs and repeated writes. |
| Recovery operator | Hard constraint | A committed local cursor, model and decision survive process exit together. Measure loss of acknowledged events (RPO) and time to first verified fresh output (RTO). |
| Test operator | Convention | 100 ms freshness, 400 messages, 1,000 bytes each, 100/s, 20 s post-publication observation. These make failures reproducible. |

At 100,000 B/s, an uninterrupted day costs 8.64 GB per replica before overhead. A 60,000 B/s pipe lacks at least 160,000 bytes over four seconds. A 2.8 s interruption needs at least 280 records of history at this rate, plus time to detect, reconnect and repair. For backlog B and sustained effective service C above incoming rate r, ideal catch-up takes at least B/(C−r) seconds. With one outstanding request, W records per reply and s bytes per record, the ideal reply rate is at most W/(RTT + Ws/C) records/s with no competing traffic. At 1 s RTT and 400,000 B/s this is 11.65/s with W=12 and 129.73/s with W=192. Shared live traffic and retries reduce that ceiling.

### Why these measurements

[Jane Street on jitter](https://www.janestreet.com/tech-talks/system-jitter-and-where-to-find-it/), [Citadel Securities on workload differences](https://www.citadelsecurities.com/careers/career-perspectives/engineering-the-systems-behind-modern-market-making/), [Jump on infrastructure](https://www.jumptrading.com/technology) and [XTX on tick-to-trade](https://www.xtxmarkets.com/careers/) motivate separate hot-path, storage and infrastructure measurements. No private targets are attributed to these firms or Renaissance.

[Meta's US replication example](https://engineering.fb.com/2008/08/20/core-infra/scaling-out/) motivates testing delayed replicas and stale reads after invalidation. [Netflix live streaming](https://netflixtechblog.com/building-a-reliable-cloud-live-streaming-pipeline-for-netflix-8627c608c967) motivates independent ingest and fallback paths. [Discord's voice architecture](https://discord.com/blog/how-discord-handles-two-and-half-million-concurrent-voice-users-using-webrtc) motivates measuring state reconstruction after reconnect. [Google SRE](https://sre.google/sre-book/addressing-cascading-failures/) motivates bounding retry amplification. [Starlink latency measurements](https://www.starlink.com/public-files/StarlinkLatency.pdf) motivate recording tails and loss alongside typical delay. All link parameters below are synthetic.

## Deleted and cutoff

Drop speculative per-replay pricing, price/size/time deduplication, bare ACK deletion and unconditional cross-region synchronous writes from the decision path. Keep an independent archive for gap repair and end-of-day replication. Sending a subset live only shifts the remaining traffic in time if both sites must eventually hold all rows. Count actual billed bytes including reads for verification, retransmission, framing and compression before estimating cost.

The current cutoff is one ordered stream per epoch and a single authoritative writer per closed interval. A snapshot of depth may repeat a previous last trade. Build minute OHLCV only from actual trade IDs. Two equal prints with distinct IDs both contribute. At snapshot-to-live handoff, establish the source watermark, validate overlap and replay the contiguous suffix. A missing anchor or expired history requires an independently verified snapshot. Do not silently resume on the first message after reconnect. This repository exercises consecutive trade IDs. A venue's depth-delta and reset rules require a separate adaptor.

## Tower

1. **Prove the stream rule.** Run `sh proofs/check.sh`. [Lean](../proofs/Recovery.lean) proves the cursor stays between the last decision and known head over any finite input list. A signal implies a verified advance to the healthy fresh head. Any later signal has a strictly larger ID. Completing a fresh healthy gap at the head produces a signal. The backlog lemmas prove non-drain under constant overload and eventual drain with positive constant spare service.
2. **Check real callbacks.** Run pytest and Cargo tests. Both implementations execute [256 Lean cases](../proofs/cases.csv) covering every subset of 106–111 after 105, with or without a 112 announcement, fresh or stale. The [six callback traces](../showcase/verify.py) also check factors. This bounds the implementation comparison. The proof assumes an honest verified prefix, clock predicate, model readiness and serialized transitions. It does not verify the parser, transport, Rust or Python source. We used direct Lean 4. [Anneal](https://github.com/google/anneal) offers a route to Rust verification and [Rattle](https://github.com/anthropics/rattle) explores dependent typing. Neither tool ran here.
3. **Measure finite resources.** Run `uv run python -m showcase.network_lab`. The [simulator](../showcase/network_lab.py) drives the actual Python ordered node, including timer ticks, subscription, recovery and signal callbacks. The downlink has finite FIFO serialization and queue admission. The reverse path adds propagation delay. Modeled bytes include admitted downlink frames and attempted 64-byte requests. Blackouts suppress sends, already scheduled frames can arrive. This model omits kernel congestion control, TLS, physical routing, scheduling stalls and correlated machine failures.
4. **Break the persistence boundary.** [Tests](../showcase/test_resilience.py) terminate a child inside and after the SQLite transaction. Before commit the reader sees 102 with no decision, after commit it sees 107 with its decision. A stale writer is rejected. [V2.1](acceptance-v2.1.md) also restarts a ClickHouse container and checks another HTTP reader after reclamation. Host loss, disk corruption and external order effects remain outside these guarantees.

### Composition rule

For one immutable log, objects are its validated prefixes. An arrow from prefix i to j is the ordered suffix (i,j]. The empty suffix is the identity. Concatenation composes arrows. Mapping a suffix to its state update is a functor into state transformations because `fold(xs ++ ys, s) = fold(ys, fold(xs, s))`, proved by `chunking`. Thus splitting repairs cannot alter the final state for a pure deterministic update. Evaluating after each chunk changes the observable decisions. Keep that effect at the verified final boundary. A two-leg strategy needs the product of both prefixes and an explicit time-skew bound. A maximum sequence number across unrelated legs has no such meaning.

```mermaid
flowchart LR
  S[Exchange ID check] --> L[Immutable local log]
  L --> R[Regional receiver]
  L --> D[Replica verification]
  R -->|gap| B[Buffer live traffic]
  B -->|request missing range| L
  B -->|validated contiguous prefix| F[Fold state]
  R -->|in order| F
  F --> G{Current healthy and fresh?}
  G -->|yes| A[Evaluate once]
  G -->|no| H[Hold or withdraw]
  A --> C[Local checkpoint and decision]
  D -->|verified closed prefix| W[Persist watermark before reclaim]
```

### Measured failure limits

[All 14 schedules](results/links.json) use a 4 s publication period. Drain starts at the final publication. Silence includes startup and the last gap up to termination. A dash means no completion before fault or observation cutoff. A count includes decisions before any outage.

| Schedule | Final cursor / 400 | Drain ms | Longest silence ms | Decisions |
| --- | ---: | ---: | ---: | ---: |
| Local 5 + 5 ms | 400 | 8 | 36 | 399 |
| Cross-coast 35 + 35 ms | 400 | 38 | 231 | 384 |
| Asymmetric jitter and every 13th live frame lost | 400 | 90 | 332 | 57 |
| 1 s RTT, 12 per request | 268 | — | 24000 | 0 |
| 1 s RTT, 192 per request, larger queue and timeout | 400 | 2826 | 6826 | 0 |
| 60 kB/s bottleneck | 400 | 7787 | 11577 | 10 |
| 2.8 s blackout | 400 | 1463 | 4965 | 48 |
| Same blackout with only 32 retained | 49 | — | 3851 | 48 |
| Clock uncertainty 60 ms | 400 | 8 | 4008 | 0 |
| Clock skew −50 ms | 400 | 8 | 4008 | 0 |
| Lost subscription ACK | 400 | 8 | 2147 | 190 |
| 150 ms timeout on 800 ms RTT | 264 | — | 24000 | 0 |
| Partition for the entire run | 0 | — | 24000 | 0 |
| 2 Mbps, 256-row replies slower than the 1 s timeout | 400 | 2508 | 5984 | 35 |

## Accelerate and automate

Increasing the window, queue and timeout together restored delivery on the 1 s path. The recovered input was already too old for the 100 ms budget. Keep this workload's decision path near the source or explicitly change the strategy's horizon. A 60 kB/s relay drained only after publication stopped. More retries cannot remove a persistent capacity deficit. Bound retries per peer and measure amplification as repair and retry bytes divided by useful bytes. Test overload and recovery separately.

Before this revision a reply that arrived after its retry was discarded by request ID. On the 2 Mbps schedule every reply was late, so recovery stalled at 49 of 400 while retries filled the link. Replies are now accepted by range and each consecutive timeout doubles the wait. That schedule recovers in 2.5 s. The 150 ms timeout on an 800 ms path now delivers 264 records instead of none. The 60 kB/s schedule drains 1.5 s later because a genuinely lost request now waits twice as long before its second retry. The wait still resets after every accepted reply, so a path whose round trip always exceeds `fetch_timeout_ns` pays retries on every chunk. Set the timeout above the measured round trip.

The [runner](../acceptance/run.sh) automates the measured failure cases. Before production, measure per-topic and per-route p50/p99/p99.9 age at decision and at the sink, worst silent interval, expired fraction, coverage, lag slope, queue high-water marks, actual wire bytes and restore time. Include timeouts as censored outages. Short samples cannot estimate rare tails reliably. Fail release on any stale effect, unaccounted loss, divergent recovery or unsafe deletion. Also require owner-signed freshness, availability, cost and recovery limits under sustained peak load. A silent receiver can pass every safety check and still be unusable.

Outstanding tests include redundant feeds disagreeing, split-brain fencing, disk full and lost volumes, partial writes, time-source failure, reconnect storms across many clients, asymmetric WAN partitions and durable destination loss after ACK. A permanent partition prevents guaranteed timely progress. Test withdrawal and reconciliation under that condition.

## Biggest open uncertainty

Can the real route carry burst traffic and repairs simultaneously while meeting the strategy owner's maximum time without a fresh decision?
