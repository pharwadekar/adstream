from copy import deepcopy
from typing import Any

import pytest

from contracts import events, features

Event = dict[str, Any]

COMMON: Event = {
    "schema_version": 1,
    "event_time": 100,
    "produced_at": 1_700_000_000_000,
    "user_id": 1,
    "campaign_id": 10,
}
EVENTS: dict[str, Event] = {
    "impression": COMMON
    | {
        "event_id": "i-5",
        "event_type": "impression",
        "impression_id": 5,
        "cost": 0.0001,
        "context": {f"cat{i}": i for i in range(1, 10)},
    },
    "click": COMMON | {"event_id": "c-5", "event_type": "click", "impression_id": 5},
    "conversion": COMMON
    | {
        "event_id": "v-7-1",
        "event_type": "conversion",
        "conversion_id": 7,
        "impression_ids": [3, 5],
        "last_click_time": 90,
        "attributed": True,
    },
}


@pytest.mark.parametrize("event_type", events.EVENT_TYPES)
def test_valid_event(event_type: str) -> None:
    events.validate(EVENTS[event_type])


@pytest.mark.parametrize("event_type", events.EVENT_TYPES)
def test_every_field_is_required(event_type: str) -> None:
    for field in EVENTS[event_type]:
        event = {key: value for key, value in EVENTS[event_type].items() if key != field}
        with pytest.raises(events.InvalidEventError):
            events.validate(event)


@pytest.mark.parametrize("field", events.OUTCOME_FIELDS)
def test_impression_rejects_outcomes(field: str) -> None:
    with pytest.raises(events.InvalidEventError, match=field):
        events.validate(EVENTS["impression"] | {field: 1})

    leaking_context = EVENTS["impression"]["context"] | {field: 1}
    with pytest.raises(events.InvalidEventError, match=field):
        events.validate(EVENTS["impression"] | {"context": leaking_context})


@pytest.mark.parametrize(
    ("event_type", "change"),
    [
        ("impression", {"event_time": -1}),
        ("impression", {"event_time": "100"}),
        ("impression", {"schema_version": 2}),
        ("impression", {"event_id": "c-5"}),
        ("conversion", {"impression_ids": []}),
        ("conversion", {"attributed": 1}),
    ],
)
def test_invalid_values(event_type: str, change: Event) -> None:
    with pytest.raises(events.InvalidEventError):
        events.validate(EVENTS[event_type] | change)


@pytest.mark.parametrize("event", [{}, {"event_type": "view"}, {"event_type": None}])
def test_unknown_event_type(event: Event) -> None:
    with pytest.raises(events.InvalidEventError, match="unknown event_type"):
        events.validate(event)


def test_feature_definitions_are_valid() -> None:
    definitions = features.load()

    excluded = {f["name"] for f in definitions["features"] if not f.get("model_input", True)}
    assert excluded == {"campaign_ctr_5m", "campaign_cost_1h"}


@pytest.mark.parametrize(
    ("name", "change", "message"),
    [
        ("user_clicks_1h", {"name": "user_impressions_1h"}, "defined twice"),
        ("user_clicks_1h", {"bucket_s": 7}, "window_s is not a multiple"),
        ("campaign_conversion_rate_7d", {"maturity_s": 5000}, "maturity_s is not a multiple"),
        ("campaign_ctr_change", {"minuend": "missing"}, "must be defined first"),
        ("campaign_ctr_change", {"minuend": "user_ctr_24h"}, "different entity"),
        ("user_clicks_1h", {"kind": "median"}, "not valid"),
    ],
)
def test_inconsistent_features(name: str, change: dict[str, Any], message: str) -> None:
    definitions = deepcopy(features.load())
    feature = next(f for f in definitions["features"] if f["name"] == name)
    feature.update(change)

    with pytest.raises(features.InvalidFeaturesError, match=message):
        features.check(definitions)
