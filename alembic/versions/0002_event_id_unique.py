"""dedupe logical duplicates: UNIQUE(event_id) on events_raw

The (source_id, partition, offset) PK makes a *replay* of the same Kafka
messages a no-op. But the generator also emits logical duplicates — the same
event_id at different offsets (retries, at-least-once sources). Those must
collapse to one row too, so the sink reproduces exactly the distinct-event_id
set in ground truth. A bare ``ON CONFLICT DO NOTHING`` then covers a conflict on
*either* constraint, and ``RETURNING`` yields only the genuinely-new rows, which
is what drives the aggregate deltas exactly once.

Revision ID: 0002_event_id_unique
Revises: 0001_initial_schema
Create Date: 2026-08-04
"""
from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0002_event_id_unique"
down_revision: str | None = "0001_initial_schema"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("ALTER TABLE events_raw ADD CONSTRAINT events_raw_event_id_key UNIQUE (event_id);")


def downgrade() -> None:
    op.execute("ALTER TABLE events_raw DROP CONSTRAINT IF EXISTS events_raw_event_id_key;")
