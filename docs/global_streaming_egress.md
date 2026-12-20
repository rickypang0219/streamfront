# Regional replication and egress

The [regional example](../examples/derived_consumers.py) publishes ten symbols at an origin and subscribes two of them live at the destination. A later pass fills uncovered ranges. The Rust benchmark uses a different universe and reports frame counts.

## Count what crosses the boundary

With ten symbols and five events each, this example sends ten events immediately and the remaining forty later. Relative to transmitting all fifty immediately, it reduces live traffic by 80%. If every row must eventually exist at both ends, the total is still fifty before protocol overhead, retries and compression.

A meaningful test measures actual bytes sent, duplicate bytes, on-demand fetches, delay until the replica catches up, duration of incomplete coverage and retained source history. It requires representative rates, region pairs and failure schedules. The local examples cannot estimate a provider bill.

## Verification before reclamation

An interval set answers which IDs exist. An incorrect payload can occupy a correct ID. For a closed, immutable window the [ClickHouse example](../showcase/clickhouse_store.py) provides two operations.

1. Call `destination.reconcile_from(source, request, ingested_ns=version)`. The source is authoritative. Only missing or unequal rows are written. The caller supplies a newer replacement version. The method verifies the readback.
2. Call `source.reclaim_after_verification(ack, destination=destination)`. It checks that the destination holds the whole prefix and that its content matches every retained source row, by chunk digest or row by row, before allowing the deletion primitive.

The verification pass works in chunks of at most 1,024 records. Each store first computes a row count and a digest for the chunk itself, so matching chunks cost one small query per side. Only chunks whose digests differ are read row by row, and that read traffic must be counted in a WAN design. Independent stores, immutable closed ranges and an external writer fence are application assumptions. This example has no distributed lock, consensus layer or atomic cross-store delete.

In V2.1 a bare `reclaim_verified(ack)` refuses deletion. Supplying `destination=` performs verification. HTTP stores compare ClickHouse table UUIDs to reject aliases and unknown identities. The source writes its upper sequence to a companion `_reclaimed` table before deleting rows. Cold start uses the greater of retained and reclaimed sequence numbers. Back up both tables together. This cursor prevents reuse and cannot reconstruct deleted history. The destination must retain that history independently. A configured endpoint that cannot be reached raises `ClickHouseUnavailableError`. Only `allow_memory_fallback=True`, intended for tests, permits the in-memory store.

## Before sizing the link

- Measure the route before designing around a bandwidth figure. Run `iperf3` in both directions and record RTT and loss. A single TCP flow with 1% loss on a 50 ms path is limited to roughly 2–3 Mbps by congestion control, whatever the provisioned capacity. Compare a loss-tolerant sender (`sysctl net.ipv4.tcp_congestion_control=bbr`) and several parallel flows.
- Measure what a day costs. `SELECT partition, formatReadableSize(sum(data_compressed_bytes)) FROM system.parts WHERE active AND table = '<table>' GROUP BY partition` gives the compressed size per epoch. Ship closed partitions in a compressed native format. Do not stream JSON rows.
- Choose the policy per consumer. A snapshot feed carries full state in every message, so a live dashboard or a quote check can use `Policy.LATEST_ONLY` and never spend link capacity on repair. Use the ordered policy where the path matters, such as an EWMA, a diff book or the archive.
- Sequence numbers order one topic. A factor that combines topics, such as a basis or a calendar spread, needs a consistent cut. Carry the collector's global ingest sequence in the payload and join on it.
- One outstanding chunk of 256 rows over a 60 ms round trip allows about 4,300 rows/s of repair, which is ample for a near-month subset. Server-side replay from a cursor is only worth building for long round trips such as satellite links.
