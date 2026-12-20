# Designing a regional market data relay

This is a hypothetical architecture for an exchange feed, a local data service and a foreign subscriber. Bloomberg was a design reference. No proprietary protocol, private topology or internal implementation is assumed.

```text
exchange -> venue adapter -> ordered origin log -> subscribed regional stream
                                  |                         |
                              warm store <--- range fetch --+
                                                            |
                                                     update_state
                                                            |
                                               current and fresh head
                                                            |
                                                     evaluate_signal
```

## Identity at each boundary

The exchange supplies whatever sequence or snapshot identifiers its feed supports. The collector assigns a local `EventId` for each record it receives. A relay preserves that ID and epoch. The consumer separately tracks the latest sequence it has observed and the latest contiguous sequence it has applied.

A subscription acknowledgement conveys progress. Reconstructing an order book from deltas also requires an explicitly compatible snapshot and every required delta. The included example accepts complete depth snapshots. Do not use it as a venue-specific diff-book synchronizer.

## Failure experiment

Freeze the transformation at 102 and let the transport collect 105, 106 and 107. Retrieve the missing prefix while continuing to service all subscriptions. The recovered state should match the clean path. Announcing 109 before the reply must defer evaluation until 109 is present.

The [two-language check](../showcase/verify.py) covers this experiment. Reliable recovery before the local event ID was assigned remains an adaptor responsibility. The [acceptance report](acceptance-v2.md) documents a concrete upstream loss that local resequencing could not detect.
