"""Measure the full dataset and check the assumptions the pipeline relies on.

Run with ``uv run python -m dataset.profile``. Writes ``docs/data-profile.md``
and exits with an error if an assumption does not hold.
"""

import argparse
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import duckdb

from dataset import download, impressions

DEFAULT_REPORT = Path("docs/data-profile.md")

# Each query counts rows, or groups of rows, that break the assumption.
ASSUMPTIONS = {
    "Rows are sorted by timestamp": """
        SELECT count(*) FROM (
            SELECT "timestamp" AS t, lag("timestamp") OVER (ORDER BY impression_id) AS previous
            FROM impressions
        ) WHERE t < previous
    """,
    "Conversion fields are set exactly when `conversion = 1`": """
        SELECT count(*) FROM impressions
        WHERE (conversion = 1) <> (conversion_id <> -1)
           OR (conversion = 1) <> (conversion_timestamp <> -1)
    """,
    "Every converted impression was clicked": """
        SELECT count(*) FROM impressions WHERE conversion = 1 AND click = 0
    """,
    "Conversions happen after their impression": """
        SELECT count(*) FROM impressions
        WHERE conversion = 1 AND conversion_timestamp <= "timestamp"
    """,
    "`conversion_id` and `uid` together identify one conversion": """
        SELECT count(*) FROM (
            SELECT 1 FROM impressions WHERE conversion = 1
            GROUP BY conversion_id, uid
            HAVING count(DISTINCT conversion_timestamp) > 1
                OR count(DISTINCT campaign) > 1
                OR count(DISTINCT attribution) > 1
        )
    """,
}


@dataclass(frozen=True)
class Profile:
    overview: list[tuple[str, str]]
    delays: list[tuple[str, str]]
    leakage: list[tuple[str, str]]
    violations: dict[str, int]


def _row(connection: duckdb.DuckDBPyConnection, query: str) -> tuple[float, ...]:
    row = connection.execute(query).fetchone()
    assert row is not None
    # Aggregates are NULL when no rows match, for example with no conversions.
    return tuple(0 if value is None else value for value in row)


def _duration(seconds: float) -> str:
    for unit, size in (("days", 86400), ("hours", 3600), ("minutes", 60)):
        if seconds >= size:
            return f"{seconds / size:.1f} {unit}"
    return f"{seconds:.0f} seconds"


def measure(path: Path) -> Profile:
    with impressions.connect(path.parent) as connection:
        connection.execute(
            f"CREATE VIEW impressions AS SELECT * FROM read_parquet({impressions.quote(path)})"
        )
        rows, last, clicks, converted, users, campaigns = _row(
            connection,
            """
            SELECT count(*), max("timestamp"), sum(click), sum(conversion),
                   count(DISTINCT uid), count(DISTINCT campaign)
            FROM impressions
            """,
        )
        ids, pairs, reused = _row(
            connection,
            """
            SELECT count(*), sum(users), count(*) FILTER (users > 1) FROM (
                SELECT count(DISTINCT uid) AS users FROM impressions
                WHERE conversion = 1 GROUP BY conversion_id
            )
            """,
        )
        median_user, p99_user, single = _row(
            connection,
            """
            SELECT quantile_disc(n, 0.5), quantile_disc(n, 0.99), avg((n = 1)::INT)
            FROM (SELECT count(*) AS n FROM impressions GROUP BY uid)
            """,
        )
        impression_p50, impression_p90, click_p1, click_p50, late = _row(
            connection,
            f"""
            WITH delays AS (
                SELECT conversion_timestamp AS converted_at,
                       conversion_timestamp - "timestamp" AS delay,
                       row_number() OVER (
                           PARTITION BY conversion_id, uid ORDER BY impression_id DESC
                       ) = 1 AS is_last
                FROM impressions WHERE conversion = 1
            )
            SELECT quantile_cont(delay, 0.5), quantile_cont(delay, 0.9),
                   quantile_cont(delay, 0.01) FILTER (is_last),
                   quantile_cont(delay, 0.5) FILTER (is_last),
                   avg((converted_at > {last})::INT) FILTER (is_last)
            FROM delays
            """,
        )
        cost_ratio, instant_clicks = _row(
            connection,
            """
            WITH history AS (
                SELECT *, max(CASE WHEN click = 1 THEN "timestamp" END) OVER (
                    PARTITION BY uid, campaign ORDER BY impression_id
                    ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
                ) AS last_clicked_impression
                FROM impressions
            )
            SELECT avg(cost) FILTER (click = 1) / avg(cost) FILTER (click = 0),
                   avg(("timestamp" - time_since_last_click = last_clicked_impression)::INT)
                       FILTER (time_since_last_click >= 0 AND last_clicked_impression IS NOT NULL)
            FROM history
            """,
        )
        violations = {name: int(_row(connection, query)[0]) for name, query in ASSUMPTIONS.items()}

    return Profile(
        overview=[
            ("Impressions", f"{rows:,}"),
            ("Time covered", _duration(last)),
            ("Users", f"{users:,}"),
            ("Campaigns", f"{campaigns:,}"),
            ("Clicked impressions", f"{clicks:,} ({clicks / rows:.1%})"),
            ("Impressions that led to a conversion", f"{converted:,} ({converted / rows:.1%})"),
            ("Distinct `conversion_id` values", f"{ids:,}"),
            ("Distinct conversions (`conversion_id` and `uid`)", f"{pairs:,}"),
            ("`conversion_id` values shared by several users", f"{reused:,}"),
            ("Impressions per user, median and p99", f"{median_user} and {p99_user}"),
            ("Users with a single impression", f"{single:.1%}"),
        ],
        delays=[
            ("Any impression to conversion, median", _duration(impression_p50)),
            ("Any impression to conversion, p90", _duration(impression_p90)),
            ("Last clicked impression to conversion, p1", _duration(click_p1)),
            ("Last clicked impression to conversion, median", _duration(click_p50)),
            ("Conversions after the last impression in the dataset", f"{late:.1%}"),
        ],
        leakage=[
            ("Mean `cost` of clicked relative to unclicked impressions", f"{cost_ratio:.1f}x"),
            (
                "`time_since_last_click` equal to the time since the last clicked impression "
                "of the same user and campaign",
                f"{instant_clicks:.2%}",
            ),
        ],
        violations=violations,
    )


def _table(header: tuple[str, str], rows: Sequence[tuple[str, str]]) -> str:
    lines = [f"| {left} | {right} |" for left, right in (header, ("---", "---"), *rows)]
    return "\n".join(lines)


def render(profile: Profile) -> str:
    checks = [
        (name, "holds" if count == 0 else f"**{count:,} violations**")
        for name, count in profile.violations.items()
    ]
    return f"""# Data profile

Generated by `uv run python -m dataset.profile` from the full Criteo attribution
dataset. Do not edit by hand.

The dataset is subsampled, so click and conversion rates do not represent
real-world traffic.

## Overview

{_table(("Measure", "Value"), profile.overview)}

## Conversion delay

{_table(("Measure", "Value"), profile.delays)}

## Fields that reveal outcomes

{_table(("Measure", "Value"), profile.leakage)}

`cost` is higher for clicked impressions, so it is not a safe model input.
`time_since_last_click` treats a click as if it happened when the ad was shown.
It would reveal clicks before the replay releases them, so events leave it out
and the platform computes its own version from click events.

## Assumptions

{_table(("Assumption", "Result"), checks)}
"""


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Profile the full Criteo dataset.")
    parser.add_argument("--raw", type=Path, default=download.DEFAULT_PATH)
    parser.add_argument("--impressions", type=Path, default=impressions.DEFAULT_PATH)
    parser.add_argument("--report", type=Path, default=DEFAULT_REPORT)
    args = parser.parse_args(argv)

    if not args.raw.exists():
        print(f"error: {args.raw} not found, run: uv run python -m dataset.download")
        return 1
    profile = measure(impressions.ensure(args.raw, args.impressions))
    args.report.write_text(render(profile), encoding="utf-8", newline="\n")
    print(f"wrote {args.report}")

    broken = [name for name, count in profile.violations.items() if count]
    for name in broken:
        print(f"error: assumption does not hold: {name}")
    return 1 if broken else 0


if __name__ == "__main__":
    raise SystemExit(main())
