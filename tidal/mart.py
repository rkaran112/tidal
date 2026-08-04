"""DuckDB analytical mart over the Postgres sink.

Postgres holds the transactional truth (the exactly-once story needs real
transactions); DuckDB attaches to it read-only for analytical rollups — the same
transactional-store / analytical-store split as ``cacheopt``. The mart is a
couple of views plus a summary; no data is copied, DuckDB reads Postgres live via
its ``postgres`` extension.
"""

from __future__ import annotations

from dataclasses import dataclass
from urllib.parse import urlparse

import duckdb

from tidal.config import get_settings


def _pg_dsn(url: str) -> str:
    u = urlparse(url)
    parts = [
        f"host={u.hostname or 'localhost'}",
        f"port={u.port or 5432}",
        f"dbname={(u.path or '/').lstrip('/') or 'postgres'}",
    ]
    if u.username:
        parts.append(f"user={u.username}")
    if u.password:
        parts.append(f"password={u.password}")
    return " ".join(parts)


def open_mart() -> duckdb.DuckDBPyConnection:
    """Attach Postgres read-only and (re)define the mart views."""
    con = duckdb.connect()
    con.execute("INSTALL postgres; LOAD postgres;")
    con.execute(f"ATTACH '{_pg_dsn(get_settings().database_url)}' AS pg (TYPE POSTGRES, READ_ONLY)")
    con.execute(
        """
        CREATE OR REPLACE VIEW mart_daily_entity AS
        SELECT day, entity_id, sum_measure, event_count, revision,
               closed_at IS NOT NULL AS closed
        FROM pg.daily_agg
        """
    )
    con.execute(
        """
        CREATE OR REPLACE VIEW mart_daily_totals AS
        SELECT day,
               sum(sum_measure)  AS total_measure,
               sum(event_count)  AS total_events,
               count(*)          AS entities,
               sum(revision)     AS amendments
        FROM pg.daily_agg
        GROUP BY day
        ORDER BY day
        """
    )
    return con


@dataclass
class MartSummary:
    daily_totals: list[tuple[object, ...]]
    top_entities: list[tuple[object, ...]]
    amendments: int
    quarantined: int


def summarize(con: duckdb.DuckDBPyConnection) -> MartSummary:
    daily = con.execute("SELECT * FROM mart_daily_totals").fetchall()
    top = con.execute(
        "SELECT entity_id, sum(sum_measure) AS s, sum(event_count) AS n "
        "FROM mart_daily_entity GROUP BY entity_id ORDER BY s DESC LIMIT 10"
    ).fetchall()
    amend = con.execute("SELECT count(*) FROM pg.amendments").fetchone()
    quar = con.execute("SELECT count(*) FROM pg.quarantine").fetchone()
    return MartSummary(
        daily_totals=daily,
        top_entities=top,
        amendments=amend[0] if amend else 0,
        quarantined=quar[0] if quar else 0,
    )


def main() -> None:
    con = open_mart()
    s = summarize(con)
    print("daily totals (via DuckDB -> Postgres):")
    print(f"  {'day':>12} {'measure':>14} {'events':>10} {'entities':>9} {'amendments':>11}")
    for day, measure, events, entities, amendments in s.daily_totals:
        print(f"  {str(day):>12} {measure:>14} {events:>10} {entities:>9} {amendments:>11}")
    print(f"\ntop entities by measure (of {len(s.top_entities)} shown):")
    for entity, total, n in s.top_entities[:5]:
        print(f"  {entity:>12}  measure={total}  events={n}")
    print(f"\namendments={s.amendments}  quarantined={s.quarantined}")


if __name__ == "__main__":
    main()
