# Architecture

This is the target design for v1.0. Components are added milestone by milestone.

```mermaid
flowchart LR
  Raw[Criteo TSV] --> Prep[Timeline builder]
  Prep --> Timeline[Sorted event Parquet]
  Timeline --> Replay[Replay service]
  Replay --> Kafka[Kafka topics]
  Kafka --> Flink[Flink jobs]
  Flink --> Redis[Redis online store]
  Flink --> Kafka
  Kafka --> CH[ClickHouse]
  Timeline --> Spark[PySpark offline features]
  Spark --> Train[Training]
  Train --> MLflow[MLflow registry]
  MLflow --> API[FastAPI predict]
  Redis --> API
  API --> Kafka
  Spark --> Parity[Parity checker]
  CH --> Parity
  CH --> Dash[React dashboard]
  CH --> MCP[MCP investigation tools]
  Prom[Prometheus and Grafana] --> MCP
```

## Topics

| Topic | Key | Contents |
| --- | --- | --- |
| `ad-impressions` | user | Displayed ads, without outcomes |
| `ad-clicks` | user | Clicks, with simulated delays |
| `ad-conversions` | user | One event per conversion |
| `user-features` | user | Updated user features |
| `campaign-features` | campaign | Updated campaign features |
| `anomaly-alerts` | campaign | Campaign performance anomalies |
| `model-predictions` | user | Predictions with model version |
| `dead-letter-queue` | none | Invalid events with a reason |
| `replay-checkpoints` | fixed | Position of the replay |

Every event carries `event_id`, `schema_version`, `event_time` and
`produced_at`. Consumers must read with `isolation.level=read_committed`.

Topics are defined in `contracts/topics.yaml` and schemas in `contracts/events`. Feature rules are in [features.md](features.md).

## Time

Event time comes from the dataset and starts at 0. Wall-clock time is separate:
a fast replay can cover many event hours in a few minutes. Online features
therefore store an `as_of` event time, and readers check it instead of relying
on Redis expiry alone.

## Data characteristics

[docs/data-profile.md](data-profile.md) measures the full dataset. The findings
that shape the design:

- About half of all users have a single impression, so long user windows carry
  more signal than short ones.
- The median conversion arrives 20.7 hours after the last clicked impression,
  so labels are incomplete near any training cutoff.
- `conversion_id` is not unique. 2,910 values are shared by several users, so
  conversions are identified by `conversion_id` and user together.
- `cost` and `time_since_last_click` reveal click outcomes.
- The published description lists 45K conversions. The file contains 438,730.

## Decisions

- [ADR 0001: Write Flink jobs in Java](adr/0001-flink-jobs-in-java.md)
- [ADR 0002: Build an event timeline before replay](adr/0002-prebuilt-event-timeline.md)
- [ADR 0003: Use bucketed state for long windows](adr/0003-bucketed-window-state.md)
- [ADR 0004: Store the replay position in the same Kafka transaction as the events](adr/0004-transactional-replay.md)
