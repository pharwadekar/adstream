"""Load and validate the shared feature definitions."""

import json
from pathlib import Path
from typing import Any

import yaml
from jsonschema import Draft202012Validator

DEFINITIONS = Path(__file__).with_name("features.yaml")
SCHEMA = Path(__file__).with_name("features.schema.json")


class InvalidFeaturesError(ValueError):
    """The feature definitions are inconsistent."""


def check(definitions: dict[str, Any]) -> None:
    """Raise ``InvalidFeaturesError`` if the definitions break a rule."""
    schema = json.loads(SCHEMA.read_text(encoding="utf-8"))
    problems = [
        f"{error.json_path}: {error.message}"
        for error in Draft202012Validator(schema).iter_errors(definitions)
    ]
    if problems:
        raise InvalidFeaturesError("; ".join(problems))

    seen: dict[str, dict[str, Any]] = {}
    for feature in definitions["features"]:
        name = feature["name"]
        if name in seen:
            raise InvalidFeaturesError(f"{name}: defined twice")
        if feature["kind"] == "difference":
            for reference in (feature["minuend"], feature["subtrahend"]):
                if reference not in seen:
                    raise InvalidFeaturesError(f"{name}: {reference} must be defined first")
                if seen[reference]["entity"] != feature["entity"]:
                    raise InvalidFeaturesError(f"{name}: {reference} has a different entity")
        else:
            for field in ("window_s", "maturity_s"):
                if feature.get(field, 0) % feature["bucket_s"]:
                    raise InvalidFeaturesError(f"{name}: {field} is not a multiple of bucket_s")
        seen[name] = feature


def load(path: Path = DEFINITIONS) -> dict[str, Any]:
    definitions: dict[str, Any] = yaml.safe_load(path.read_text(encoding="utf-8"))
    check(definitions)
    return definitions
