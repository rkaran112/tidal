"""initial sink schema — the six tables from SPEC.md section 4

Revision ID: 0001_initial_schema
Revises:
Create Date: 2026-08-04
"""
from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0001_initial_schema"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE events_raw (
          source_id   TEXT        NOT NULL,
          partition   INT         NOT NULL,
          "offset"    BIGINT      NOT NULL,
          event_id    TEXT        NOT NULL,
          entity_id   TEXT        NOT NULL,
          event_time  TIMESTAMPTZ NOT NULL,
          ingest_time TIMESTAMPTZ NOT NULL DEFAULT now(),
          measure     NUMERIC     NOT NULL,
          payload     JSONB,
          PRIMARY KEY (source_id, partition, "offset")
        );
        """
    )
    op.execute('CREATE INDEX events_raw_entity_time_idx ON events_raw (entity_id, event_time);')

    op.execute(
        """
        CREATE TABLE consumer_offsets (
          consumer_group TEXT NOT NULL,
          topic          TEXT NOT NULL,
          partition      INT  NOT NULL,
          "offset"       BIGINT NOT NULL,
          updated_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
          PRIMARY KEY (consumer_group, topic, partition)
        );
        """
    )

    op.execute(
        """
        CREATE TABLE watermarks (
          topic          TEXT NOT NULL,
          partition      INT  NOT NULL,
          max_event_time TIMESTAMPTZ NOT NULL,
          watermark      TIMESTAMPTZ NOT NULL,
          last_seen_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
          idle           BOOLEAN NOT NULL DEFAULT false,
          PRIMARY KEY (topic, partition)
        );
        """
    )

    op.execute(
        """
        CREATE TABLE daily_agg (
          day         DATE NOT NULL,
          entity_id   TEXT NOT NULL,
          sum_measure NUMERIC NOT NULL DEFAULT 0,
          event_count BIGINT  NOT NULL DEFAULT 0,
          revision    INT     NOT NULL DEFAULT 0,
          closed_at   TIMESTAMPTZ,
          updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
          PRIMARY KEY (day, entity_id)
        );
        """
    )

    op.execute(
        """
        CREATE TABLE amendments (
          id               BIGSERIAL PRIMARY KEY,
          day              DATE NOT NULL,
          entity_id        TEXT NOT NULL,
          delta_sum        NUMERIC NOT NULL,
          delta_count      BIGINT NOT NULL,
          reason           TEXT NOT NULL,
          event_id         TEXT,
          lateness_seconds BIGINT,
          applied_at       TIMESTAMPTZ NOT NULL DEFAULT now()
        );
        """
    )

    op.execute(
        """
        CREATE TABLE quarantine (
          event_id         TEXT PRIMARY KEY,
          entity_id        TEXT,
          event_time       TIMESTAMPTZ,
          measure          NUMERIC,
          lateness_seconds BIGINT,
          quarantined_at   TIMESTAMPTZ NOT NULL DEFAULT now()
        );
        """
    )


def downgrade() -> None:
    for table in (
        "quarantine",
        "amendments",
        "daily_agg",
        "watermarks",
        "consumer_offsets",
        "events_raw",
    ):
        op.execute(f"DROP TABLE IF EXISTS {table};")
