# Functional structure of the streaming kernel

The simplest specification is a fold over fully ordered events. Let `U(state, event)` be a deterministic update, and let `E(state, id)` be a potentially expensive strategy evaluation.

```text
fold(U, s, X ++ Y) = fold(U, fold(U, s, X), Y)
```

This law lets a repair cross network chunk boundaries without changing the final result. It does **not** permit sorting by anything other than the required order, skipping distinct rows, or running `E` after every chunk. An exponentially weighted variance is a useful counterexample to skipping history.

## Three independently testable functions

| Boundary | Input | Output |
| --- | --- | --- |
| Transport | Clock tick, open, close or incoming frame | New connection state and commands |
| Ordered subscription | Validated frame and topic state | Contiguous envelopes, health and optional fetch |
| Strategy | Envelopes plus the current node and freshness | Updated model and zero or one decision |

The transport resembles a Mealy machine. Its outputs depend on both the previous state and this input. The strategy combines a left fold with a guarded observation. The implementations use mutable buffers for efficiency and expose explicit effects at their boundaries.

The Python [protocol](../foundation_model/signals.py) and Rust [trait](../foundation-rs/src/signals.rs) specify the same hooks. Health is combined conservatively for a two-leg factor. Both sides must be current at the same timestamp. The [example](../examples/derived_consumers.py) uses an exact timestamp join, so unequal timestamps require a separately designed alignment policy.

## What to test

- Splitting a complete range across different valid reply chunks leaves the same state.
- Repeating an acknowledged row or a reply leaves state and evaluation counts unchanged.
- Increasing the known head during recovery can postpone a decision or move it forward.
- Replaying an older batch after a newer observation cannot produce an obsolete decision.

These are behavioral properties of the implementation. The language, choice of container and static type system alone cannot establish them.
