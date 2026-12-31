# AdStream

A real-time advertising event streaming and ML feature platform that runs locally.

AdStream replays historical ad impressions as a live event stream, computes
user and campaign features online and offline, checks that the two agree, and
serves click and conversion predictions from them.

## Status

Early development. Historical events can be replayed into Kafka as a live stream.
Nothing consumes them yet.

## Run the local services

Requires Docker with Compose v2.

```sh
docker compose up -d --wait
bash infra/smoke-test.sh
docker compose down
```

Create the Kafka topics once, or use `reset` to delete all events and start over:

```sh
uv run python -m tools.topics create
```

Kafka listens on `127.0.0.1:9092` and Redis on `127.0.0.1:6379`. To change the
ports, copy `.env.example` to `.env` and edit it. `docker compose down` keeps
stored data. Add `--volumes` to delete it.

## Prepare the data

Requires [uv](https://docs.astral.sh/uv/) and about 2 GB of free disk space.

```sh
uv sync
uv run python -m dataset.download                      # 653 MB, resumes if interrupted
uv run python -m dataset.timeline --sample-percent 5   # sample for development
uv run python -m dataset.timeline                      # all 22.9M events
```

Files are written to `data/`, which git ignores. See the
[data profile](docs/data-profile.md) for what the dataset contains.

## Replay events

With the services running, the topics created and a timeline built:

```sh
uv run python -m services.replay --timeline data/timeline/users-5pct.parquet
```

Press Ctrl+C to pause and run the same command to continue. `--rate 5000` sets
the events per second. `--speed 3600` keeps the original gaps between events and
plays one hour per second instead. Switching to another timeline requires
`uv run python -m tools.topics reset`.

Events that do not match their schema go to the `dead-letter-queue` topic with a
reason, and the replay continues. To try them again, for example after
correcting a schema:

```sh
uv run python -m services.dead_letters
```

Republished events keep their original event time, so consumers see them as
late.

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
