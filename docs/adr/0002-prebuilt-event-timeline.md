# ADR 0002: Build an event timeline before replay

Status: accepted

## Context

Each dataset row describes an impression together with its later outcomes.
Publishing a row as it stands would leak the future. Conversions can arrive up
to 30 days after the impression, so splitting rows during replay would require
a large buffer of pending events that has to survive restarts.

The dataset has no click timestamps, and several impressions can share one
`conversion_id`.

## Decision

A batch step splits rows into impression, click and conversion events, removes
duplicate conversions, and writes one timeline sorted by event time.

Click delays are simulated from a seeded distribution keyed on `event_id`.

## Consequences

- The replay service only tracks its position in a file, so resuming is simple.
- Leakage rules can be tested on the timeline without running Kafka.
- Every run produces the same events.
- The timeline uses extra disk space.
- Click timing is synthetic. Any result that depends on it must say so.
