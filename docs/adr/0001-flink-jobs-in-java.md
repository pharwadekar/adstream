# ADR 0001: Write Flink jobs in Java

Status: accepted

## Context

The rest of the platform is Python. Flink jobs could use PyFlink to keep one
language, or Java to use Flink's native API.

## Decision

Write the streaming jobs in Java 17.

## Consequences

- Full access to keyed state, timers and the operator test harnesses.
- No per-record cost of moving data between the JVM and Python workers.
- Contributors need a second toolchain. Builds run in a JDK 17 container so the
  local Java version does not matter.
- Feature logic exists in both Java and PySpark. Shared definitions and golden
  fixtures must keep the two in agreement.
