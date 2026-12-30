# AdStream

A real-time advertising event streaming and ML feature platform that runs locally.

AdStream replays historical ad impressions as a live event stream, computes
user and campaign features online and offline, checks that the two agree, and
serves click and conversion predictions from them.

## Status

Early development. Milestone 0 (project foundation) is in progress. Only the
local Kafka and Redis services run so far.

## Run the local services

Requires Docker with Compose v2.

```sh
docker compose up -d --wait
bash infra/smoke-test.sh
docker compose down
```

Kafka listens on `localhost:9092` and Redis on `localhost:6379`. To change the
ports, copy `.env.example` to `.env` and edit it. `docker compose down` keeps
stored data. Add `--volumes` to delete it.

## Planned stack

| Area | Technology |
| --- | --- |
| Event streaming | Apache Kafka |
| Stream processing | Apache Flink (Java 17) |
| Online feature store | Redis |
| Offline features | PySpark, Parquet |
| Models | scikit-learn, XGBoost, PyTorch, MLflow |
| Serving | FastAPI |
| Analytics and dashboard | ClickHouse, React |
| Monitoring | Prometheus, Grafana |

## Data

AdStream uses the
[Criteo Attribution Modeling for Bidding Dataset](https://huggingface.co/datasets/criteo/criteo-attribution-dataset)
(Diemert, Meynet, Galland and Lefortier, AdKDD 2017), licensed under
CC BY-NC-SA 4.0. The dataset is not redistributed in this repository. Its cost
fields are transformed values, not real prices.
