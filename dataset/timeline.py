"""Split impressions into a timeline of events, each placed when it happened.

Run with ``uv run python -m dataset.timeline``. See docs/adr/0002 for why this
is a separate step from the replay.
"""

import argparse
import json
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import duckdb

from contracts.events import SCHEMA_VERSION
from dataset import download, impressions

DEFAULT_DIR = Path("data/timeline")
CONTEXT_COLUMNS = tuple(f"cat{i}" for i in range(1, 10))


class TimelineError(Exception):
    """The timeline does not match the raw data or breaks an ordering rule."""


@dataclass(frozen=True)
class Settings:
    """Everything that affects the content of a timeline."""

    seed: int = 1
    click_delay_mean_s: int = 30
    click_delay_max_s: int = 600
    sample_percent: float = 100.0


def _uniform(key: str) -> str:
    """Return SQL for a repeatable number in (0, 1] derived from ``key``."""
    return f"((md5_number_lower({key})::DOUBLE + 1) / 18446744073709551616.0)"


def _create_views(connection: duckdb.DuckDBPyConnection, source: Path, settings: Settings) -> None:
    # Sample whole users, so that each sampled user keeps a full history.
    connection.execute(
        f"""
        CREATE VIEW impressions AS
        SELECT * FROM read_parquet({impressions.quote(source)})
        WHERE {_uniform("'sample:' || uid")} <= {settings.sample_percent / 100}
        """
    )
    # Exponential delay. A click must come before the conversion it led to.
    delay = f"""
        least(
            greatest(
                round(-{settings.click_delay_mean_s}
                      * ln({_uniform(f"'click:{settings.seed}:' || impression_id")})),
                1
            ),
            {settings.click_delay_max_s},
            CASE WHEN conversion = 1 THEN conversion_timestamp - "timestamp" - 1 END
        )::BIGINT
    """
    connection.execute(
        f"""
        CREATE TABLE clicks AS
        SELECT impression_id, uid, campaign, "timestamp" + {delay} AS click_time,
               conversion, conversion_id, conversion_timestamp, attribution
        FROM impressions WHERE click = 1
        """
    )
    context = ", ".join(f"{name} := {name}" for name in CONTEXT_COLUMNS)
    connection.execute(
        f"""
        CREATE VIEW events AS
        SELECT 'i-' || impression_id AS event_id, 'impression' AS event_type, 0 AS type_order,
               "timestamp" AS event_time, uid AS user_id, campaign AS campaign_id,
               impression_id, cost, struct_pack({context}) AS context,
               NULL::BIGINT AS conversion_id, NULL::BIGINT[] AS impression_ids,
               NULL::BIGINT AS last_click_time, NULL::BOOLEAN AS attributed
        FROM impressions
        UNION ALL BY NAME
        SELECT 'c-' || impression_id AS event_id, 'click' AS event_type, 1 AS type_order,
               click_time AS event_time, uid AS user_id, campaign AS campaign_id, impression_id
        FROM clicks
        UNION ALL BY NAME
        SELECT 'v-' || conversion_id || '-' || uid AS event_id, 'conversion' AS event_type,
               2 AS type_order, any_value(conversion_timestamp) AS event_time, uid AS user_id,
               any_value(campaign) AS campaign_id, conversion_id,
               list(impression_id ORDER BY impression_id) AS impression_ids,
               max(click_time) AS last_click_time, bool_or(attribution = 1) AS attributed
        FROM clicks WHERE conversion = 1
        GROUP BY conversion_id, uid
        """
    )


def _count(connection: duckdb.DuckDBPyConnection, query: str) -> int:
    row = connection.execute(query).fetchone()
    assert row is not None
    return int(row[0] or 0)


def _verify(connection: duckdb.DuckDBPyConnection, timeline: Path) -> dict[str, int]:
    """Compare the written file with the source and return its event counts."""
    connection.execute(
        f"CREATE VIEW timeline AS SELECT * FROM read_parquet({impressions.quote(timeline)})"
    )
    expected = {
        "impression": "SELECT count(*) FROM impressions",
        "click": "SELECT sum(click) FROM impressions",
        "conversion": """
            SELECT count(*) FROM (
                SELECT DISTINCT conversion_id, uid FROM impressions WHERE conversion = 1
            )
        """,
    }
    counts = {}
    for event_type, query in expected.items():
        counts[event_type] = _count(
            connection, f"SELECT count(*) FROM timeline WHERE event_type = '{event_type}'"
        )
        wanted = _count(connection, query)
        if counts[event_type] != wanted:
            raise TimelineError(f"{event_type}: expected {wanted} events, got {counts[event_type]}")

    rules = {
        "events are out of order": """
            SELECT count(*) FROM (
                SELECT sequence, event_time,
                       lag(sequence, 1, -1) OVER (ORDER BY file_row_number) AS previous_sequence,
                       lag(event_time, 1, 0) OVER (ORDER BY file_row_number) AS previous_time
                FROM read_parquet({path}, file_row_number = true)
            ) WHERE sequence <> previous_sequence + 1 OR event_time < previous_time
        """,
        "clicks happen before their impression": """
            SELECT count(*) FROM timeline AS c JOIN impressions AS i USING (impression_id)
            WHERE c.event_type = 'click' AND c.event_time < i."timestamp"
        """,
        "conversions happen before their last click": """
            SELECT count(*) FROM timeline
            WHERE event_type = 'conversion' AND event_time <= last_click_time
        """,
        "converted impressions are missing": """
            SELECT (SELECT sum(conversion) FROM impressions)
                 - (SELECT sum(len(impression_ids)) FROM timeline)
        """,
    }
    for problem, query in rules.items():
        found = _count(connection, query.replace("{path}", impressions.quote(timeline)))
        if found:
            raise TimelineError(f"{problem}: {found}")
    return counts


def build(source: Path, output: Path, settings: Settings) -> dict[str, int]:
    """Write the timeline and a manifest next to it. Return the event counts."""
    partial = output.with_name(output.name + ".tmp")
    with impressions.connect(output.parent) as connection:
        _create_views(connection, source, settings)
        connection.execute(
            f"""
            COPY (
                SELECT row_number() OVER () - 1 AS sequence, * EXCLUDE (type_order)
                FROM (
                    SELECT * FROM events
                    ORDER BY event_time, type_order, impression_id, conversion_id, user_id
                )
            ) TO {impressions.quote(partial)} (FORMAT parquet, COMPRESSION zstd)
            """
        )
        try:
            counts = _verify(connection, partial)
        except TimelineError:
            partial.unlink()
            raise
    partial.replace(output)

    manifest = {
        "source_sha256": download.CRITEO.sha256,
        "schema_version": SCHEMA_VERSION,
        "settings": asdict(settings),
        "events": counts,
    }
    output.with_suffix(".json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return counts


def to_event(row: dict[str, Any], produced_at: int) -> dict[str, Any]:
    """Turn a timeline row into an event that matches its schema."""
    event = {key: value for key, value in row.items() if value is not None and key != "sequence"}
    return event | {"schema_version": SCHEMA_VERSION, "produced_at": produced_at}


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build the event timeline.")
    parser.add_argument("--raw", type=Path, default=download.DEFAULT_PATH)
    parser.add_argument("--impressions", type=Path, default=impressions.DEFAULT_PATH)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_DIR)
    parser.add_argument(
        "--sample-percent", type=float, default=100.0, help="percentage of users to include"
    )
    args = parser.parse_args(argv)
    if not 0 < args.sample_percent <= 100:
        parser.error("--sample-percent must be above 0 and at most 100")
    if not args.raw.exists():
        print(f"error: {args.raw} not found, run: uv run python -m dataset.download")
        return 1

    full = args.sample_percent == 100
    output = args.output_dir / (
        "full.parquet" if full else f"users-{args.sample_percent:g}pct.parquet"
    )
    settings = Settings(sample_percent=args.sample_percent)
    try:
        counts = build(impressions.ensure(args.raw, args.impressions), output, settings)
    except TimelineError as error:
        print(f"error: {error}")
        return 1
    print(f"wrote {output}")
    for event_type, count in counts.items():
        print(f"  {event_type}: {count:,}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
