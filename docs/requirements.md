# Requirements

Issues and pull requests refer to these IDs. Numbers in the non-functional
section are targets. Measured results will be recorded in `docs/benchmarks/`.

## High-level requirements

| ID | Requirement |
| --- | --- |
| HLR-1 | Replay historical events in event-time order at configurable speed. |
| HLR-2 | Never expose an outcome before it would have happened. |
| HLR-3 | Compute user and campaign features continuously. |
| HLR-4 | Online and offline features agree at the same event time. |
| HLR-5 | Serve calibrated click and conversion probabilities. |
| HLR-6 | Track, compare, promote and roll back models. |
| HLR-7 | Show campaign, pipeline and model health, and raise alerts. |
| HLR-8 | Survive injected failures without losing or double-counting events. |
| HLR-9 | Explain campaign performance changes with evidence. |
| HLR-10 | A new user can run the demo from the README. |

## Functional requirements

### Data and replay

- **FR-1** Download the dataset with checksum and schema validation.
- **FR-2** Build a sorted event timeline with one conversion event per
  `conversion_id` and user.
- **FR-3** Replay at a fixed event rate or an event-time speed-up, with pause,
  resume and checkpoint.
- **FR-4** Exclude outcome fields from impression events and prediction inputs:
  `click`, `conversion`, `conversion_timestamp`, `conversion_id`,
  `attribution`, `click_pos`, `click_nb`, `cpo` and `time_since_last_click`.
  Exclude `cost` from model inputs.
- **FR-5** Send invalid events to `dead-letter-queue` with a reason, and
  support reprocessing.

### Features

- **FR-6** User features: impressions (5m, 1h, 24h, 7d), clicks (1h, 24h),
  smoothed CTR (24h, 7d), campaign frequency, distinct campaigns (24h) and time
  since last click.
- **FR-7** Campaign features: smoothed CTR (1h, 24h), impressions, cost (1h),
  matured conversion rate and CTR change from baseline. A 5m CTR is for display
  only, because volume per campaign is too low.
- **FR-8** Raise anomaly alerts on deviation from baseline, with a
  minimum-volume rule.
- **FR-9** Compute the same features offline in PySpark, correct as of each
  event.
- **FR-10** Report parity by feature, with mismatch causes.

### Models and serving

- **FR-11** Train logistic regression, XGBoost, a PyTorch embedding model and
  DeepFM.
- **FR-12** Predict click probability and post-click conversion probability,
  both calibrated.
- **FR-13** `POST /predict` accepts user, campaign and context features, and
  returns probabilities, model version, feature age and latency.
- **FR-14** Fall back to default features when Redis is unavailable, and flag
  the response as degraded.
- **FR-15** Promote a model only if it passes metric gates, with one-command
  rollback.

### Operations

- **FR-16** Dashboard pages for campaigns, pipeline health, model performance
  and the failure lab.
- **FR-17** Failure lab: stopped consumer, duplicate events, delayed
  conversions, Redis outage, malformed events, traffic spike and bad model.
- **FR-18** Read-only MCP tools: `get_campaign_metrics`,
  `get_feature_freshness`, `get_model_performance`, `get_consumer_lag` and
  `compare_time_windows`.

## Non-functional requirements

| ID | Area | Target |
| --- | --- | --- |
| NFR-1 | Throughput | 5,000 events/s sustained, 10,000 as a stretch goal |
| NFR-2 | Freshness | Event produced to Redis updated, p95 under 5 s at 1,000 events/s |
| NFR-3 | Latency | Redis read p95 under 5 ms, `/predict` p95 under 25 ms at 200 requests/s |
| NFR-4 | Recovery | Normal consumer lag within 60 s of a single component restart |
| NFR-5 | Correctness | No lost events, counts match offline for at least 99.9% of sampled rows, ratios within 1e-6 |
| NFR-6 | Resources | Core stack within 16 GB of memory |
| NFR-7 | Quality | At least 80% coverage on core logic, with lint, types and tests required to merge |
| NFR-8 | Security | No secrets in git, services bound to localhost, failure lab off by default |
| NFR-9 | Licensing | No dataset files or trained weights in git, synthetic test fixtures only |

## Out of scope for v1.0

Kubernetes, Terraform, cloud deployment, Feast, live bidding and other datasets.
