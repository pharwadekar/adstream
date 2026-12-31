# Feature semantics

[`contracts/features.yaml`](../contracts/features.yaml) is the only place where
features are defined. The online (Flink) and offline (PySpark) implementations
must follow it and the rules below, so that both produce the same values.

## Time

All times are event time in whole seconds. A feature evaluated at time `t`
uses only events with `event_time < t`. Events in the same second are left out,
because their order is not known.

A window of `window_s` seconds with buckets of `bucket_s` seconds covers:

```
floor(t / bucket_s) * bucket_s - window_s <= event_time < t
```

The start of the window is aligned to a bucket, so a window can be up to one
bucket longer than its name says. The end is exact.

## Kinds

| Kind | Value | When there are no events |
| --- | --- | --- |
| `count` | Number of events | 0 |
| `sum_cost` | Sum of `cost` | 0 |
| `distinct_campaigns` | Number of different campaigns | 0 |
| `seconds_since_last` | `t` minus the latest `event_time` in the window | null |
| `smoothed_ctr` | Smoothed click rate, see below | `prior_rate` |
| `matured_conversion_rate` | Conversion rate of old clicks, see below | null |
| `difference` | `minuend - subtrahend` | From its inputs |

**Smoothed CTR** pulls the rate towards `prior_rate` when there is little data:

```
(clicks + prior_rate * prior_weight) / (impressions + prior_weight)
```

Clicks and impressions are counted in the same window by their own event time.
A click can fall inside the window while its impression falls just before it.

**Matured conversion rate** only looks at clicks that had time to convert.
Shift the window back by `maturity_s`. The denominator is the number of clicks
in the shifted window. The numerator is the number of conversions whose
`last_click_time` is in the shifted window and which happened within
`maturity_s` of it. Conversions that take longer are not counted, so this is
lower than the final conversion rate.

## Model inputs

Features are model inputs unless `model_input` is `false`. `campaign_cost_1h`
is excluded because cost is correlated with clicks. `campaign_ctr_5m` is for
display only, because volume per campaign is too low.
