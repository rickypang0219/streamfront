# Regional replication and egress

The [regional example](../examples/derived_consumers.py) publishes ten symbols at an origin and subscribes two of them live at the destination. A later pass fills uncovered ranges. The Rust benchmark uses a different universe and reports frame counts.

## Count what crosses the boundary

With ten symbols and five events each, this example sends ten events immediately and the remaining forty later. Relative to transmitting all fifty immediately, it reduces live traffic by 80%. If every row must eventually exist at both ends, the total is still fifty before protocol overhead, retries and compression.

A meaningful test measures actual bytes sent, duplicate bytes, on-demand fetches, delay until the replica catches up, duration of incomplete coverage and retained source history. It requires representative rates, region pairs and failure schedules. The local examples cannot estimate a provider bill.

## Verification before reclamation

An interval set answers which IDs exist. An incorrect payload can occupy a correct ID. For a closed, immutable window the [ClickHouse example](../showcase/clickhouse_store.py) provides two operations.

1. Call `destination.reconcile_from(source, request, ingested_ns=version)`. The source is authoritative. Only missing or unequal rows are written. The caller supplies a newer replacement version. The method verifies the readback.
2. Call `source.reclaim_after_verification(ack, destination=destination)`. It checks the destination prefix and compares every retained source row before allowing the deletion primitive.

The verification pass reads both sides in chunks of at most 1,024 records. That read traffic must be counted in a WAN design. Independent stores, immutable closed ranges and an external writer fence are application assumptions. This example has no distributed lock, consensus layer or atomic cross-store delete.

In V2.1 a bare `reclaim_verified(ack)` refuses deletion. Supplying `destination=` performs verification. HTTP stores compare ClickHouse table UUIDs to reject aliases and unknown identities. The source writes its upper sequence to a companion `_reclaimed` table before deleting rows. Cold start uses the greater of retained and reclaimed sequence numbers. Back up both tables together. This cursor prevents reuse and cannot reconstruct deleted history. The destination must retain that history independently. Check `backend == "clickhouse_http"` at startup when durable storage is required because the example can fall back to memory.
