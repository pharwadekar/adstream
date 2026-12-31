"""Load the event schemas and validate events against them."""

import json
from functools import cache
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator

EVENT_TYPES = ("impression", "click", "conversion")
SCHEMA_VERSION = 1

# Dataset columns that describe what happened after an impression, or that are
# correlated with it. Impression events must never carry them.
OUTCOME_FIELDS = (
    "click",
    "click_pos",
    "click_nb",
    "conversion",
    "conversion_timestamp",
    "conversion_id",
    "attribution",
    "cpo",
    "time_since_last_click",
)


class InvalidEventError(ValueError):
    """An event does not match its schema."""


@cache
def validator(event_type: str) -> Draft202012Validator:
    path = Path(__file__).parent / f"{event_type}.v{SCHEMA_VERSION}.json"
    schema = json.loads(path.read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema)


def validate(event: dict[str, Any]) -> None:
    """Raise ``InvalidEventError`` with every problem found in ``event``."""
    event_type = event.get("event_type")
    if event_type not in EVENT_TYPES:
        raise InvalidEventError(f"unknown event_type: {event_type!r}")
    problems = [
        f"{error.json_path}: {error.message}" for error in validator(event_type).iter_errors(event)
    ]
    if problems:
        raise InvalidEventError("; ".join(sorted(problems)))


def parse(payload: str | bytes) -> dict[str, Any]:
    """Decode and validate an event. Raise ``InvalidEventError`` if either fails."""
    try:
        event = json.loads(payload)
    except ValueError as error:
        raise InvalidEventError(f"not valid JSON: {error}") from error
    if not isinstance(event, dict):
        raise InvalidEventError("not a JSON object")
    validate(event)
    return event
