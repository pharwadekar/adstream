# ADR 0004: Store the replay position in the same Kafka transaction as the events

Status: accepted

## Context

The replay must be able to stop at any moment, including a crash, and continue
without skipping or repeating events. It therefore has to remember its position.

If the position is saved separately from the events, for example in a file, a
crash between the two steps leaves them out of step. Saving the position after
publishing repeats a batch on restart. Saving it before publishing loses one. A
file can also outlive a Kafka volume that was deleted, which would skip events.

## Decision

Publish events in small batches. Each batch is one Kafka transaction that also
writes the new position to the `replay-checkpoints` topic. Kafka applies all of
it or none of it.

On start, the replay reads the latest committed position from that topic. The
checkpoint also stores an ID of the timeline, and the replay refuses to continue
with a different one.

## Consequences

- A crash causes neither gaps nor duplicates for consumers that read with
  `isolation.level=read_committed`. All consumers in this project must set it.
- Consumers that read uncommitted data can see events from aborted batches.
- Events become visible when their batch commits, which adds up to one batch
  interval (0.2 seconds) of delay.
- Only one replay can run at a time. Starting a second one makes Kafka reject
  the first, because they share a transactional ID.
- Transaction markers use offsets too, so offsets are not an exact event count.
- Resetting the topics also resets the position.
