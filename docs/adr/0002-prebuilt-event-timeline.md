# ADR 0002: Build an event timeline before replay

Status: accepted

## Context

Each dataset row describes an impression together with its later outcomes.
Publishing a row as it stands would leak the future. Conversions can arrive up
to 30 days after the impression, so splitting rows during replay would require
a large buffer of pending events that has to survive restarts.

The dataset has no click timestamps, and several impressions can share one
`conversion_id`. The same `conversion_id` can also belong to unrelated users.

## Decision

A batch step splits rows into impression, click and conversion events, removes
duplicate conversions, and writes one timeline sorted by event time.

Conversions are identified by `conversion_id` and user together.

Click delays are simulated. They follow an exponential distribution with a mean
of 30 seconds and a maximum of 10 minutes, derived from a seed and the
impression ID. The mean is an assumption, not a measurement. A click is moved
earlier if it would otherwise fall after the conversion it led to.

A development sample keeps a percentage of users with their full history,
because the first rows of the file only cover a few hours.

## Consequences

- The replay service only tracks its position in a file, so resuming is simple.
- Leakage rules can be tested on the timeline without running Kafka.
- Every run produces the same events.
- The full timeline uses about 450 MB of disk space.
- Click timing is synthetic. Any result that depends on it must say so.
