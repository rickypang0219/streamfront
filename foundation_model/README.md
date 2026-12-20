# Ordered recovery protocol

[Streamfront](../README.md) has a transport state machine and a separate sequence state machine per topic. Both return data and commands. Their callers own sockets, timers, scheduling and persistence.

## State needed for recovery

- `ConnGen` identifies a socket lifecycle. A delayed frame from an old connection cannot satisfy a current request.
- `EventId` contains epoch, topic and sequence number. Each topic has its own cursor and observed upper bound.
- The cursor advances only for emitted records. The upper bound includes the current subscription acknowledgement, accepted live events and heartbeat announcements. It survives overflow of the pending window.
- The buffer retains the nearest live events, with one active fetch per topic. A reply is validated as a separate chunk. Receiving a chunk larger than the live window cannot displace that window.

## Transition example

```text
LIVE through 102
  receive 105              -> SYNCING, request 103..104
  receive 107              -> SYNCING, remember head 107
  reply 103..104           -> update 103..105, request 106, no evaluation
  heartbeat 109            -> remember head 109, no second overlapping request
  reply 106                -> update 106..107, request 108..109, no evaluation
  reply 108..109           -> update 108..109, HEALTHY, evaluate once at 109 if fresh
```

A late live packet can also finish the outstanding range. Any subsequent RPC response for that range is ignored. A reply is accepted when its range equals the outstanding chunk, even if it answers an earlier retry, because every row is validated by its `EventId`. Each consecutive timeout doubles the wait, up to 64 times `fetch_timeout_ns`, and retries still end in a reconnect. An accepted acknowledgement or reply, or live rows that complete the outstanding chunk, reset the wait.

Incomplete replies and identity errors fault the topic and cannot create a signal. A fault needs an operator-controlled recovery from a trusted baseline. A newer epoch in a subscription acknowledgement is a rollover rather than a fault: pending rows are dropped, the step reports `EPOCH_ROLLOVER` and the topic resynchronizes in the new epoch. An older epoch faults with `EPOCH_MISMATCH`, because epochs only move forward. A live frame from a newer epoch triggers a new subscription, and one from an older epoch is ignored. A timestamp regression increments `time_regressions` without faulting, because the sequence number orders the stream. The age check still uses each row's own timestamp.

Large repairs can advance internal state over several complete chunks. Every intermediate row carries `REPLAY_HISTORICAL`. Only the current end of a completed recovery is `REPLAY_FRONTIER`. Ordinary in-order input is `LIVE`.

## Consumer contract

Use [SignalProcessor](signals.py) with [ProdNetNode](net_fsm.py) and `Policy.ORDERED`. The equivalent Rust entry points are [signals.rs](../foundation-rs/src/signals.rs) and [net_fsm.rs](../foundation-rs/src/net_fsm.rs).

1. Route every emitted row through the processor exactly in delivery order. A processor cursor can be seeded from a matching model checkpoint.
2. Update the state for each input. Do not send strategy actions inside the update. The application must quarantine or rebuild invalid state. The MM example latches invalid input until restarted.
3. Check health, explicit freshness, validity, emission mode and the current event identity. Evaluate once at most for the final row. For a live age budget use a Python freshness predicate or Rust’s `on_step_if_fresh` so the check includes time spent rebuilding state. Duplicate batches do not retry a skipped evaluation.
4. A sink with outstanding work should compare the returned identity with the current head again before committing. A graceful withdrawal on degraded health remains independent of pricing.

The Python compatibility method `on_envelope` retains a diagnostic row per envelope. It is intended for the original offline probes. Its history can grow indefinitely. Use the batch processor for streaming. The simpler [integer client](model.py) also accepts an optional `evaluate_signal` callback after its ordered drain. It lacks the network node's epoch, heartbeat and freshness controls.

## Limits

A pending window bounds stored live payloads. A single response and its emitted batch also occupy memory. Recovery requires the origin or a warm store to retain missing records. Repeated timeouts and missing history can prevent convergence.

Sequence continuity begins where the publisher assigns the ID. A loss before that point can leave local IDs contiguous. A trusted exchange sequence, a snapshot or a separate source-integrity check must cover the earlier boundary. A topic's transport health also cannot establish economic freshness. Other subscriptions can keep a shared connection alive.
