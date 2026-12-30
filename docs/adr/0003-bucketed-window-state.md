# ADR 0003: Use bucketed state for long windows

Status: accepted

## Context

Features cover windows from 5 minutes to 7 days. With Flink's built-in sliding
windows, a 24-hour window that advances every minute assigns each event to
1,440 overlapping windows.

## Decision

Keep per-key counts in fixed-size time buckets inside a `KeyedProcessFunction`,
and sum the buckets that fall inside each window. Timers remove expired buckets.

## Consequences

- Each event updates one bucket per bucket size instead of 1,440 windows.
- One state layout serves several window lengths.
- Window edges are accurate to one bucket. Bucket sizes are part of the feature
  definition, and the offline implementation must use the same ones.
- Expiry and late events need explicit handling and tests.
