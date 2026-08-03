"""Alembic environment. URL comes from tidal's settings so there is one source of
truth for the sink connection string. Migrations are raw SQL (no ORM metadata),
so ``target_metadata`` stays None and autogenerate is not used.
"""

from __future__ import annotations

from sqlalchemy import engine_from_config, pool

from alembic import context
from tidal.config import get_settings

config = context.config

# Force the psycopg (v3) dialect; tidal ships psycopg 3, not psycopg2, which is
# SQLAlchemy's default driver for a bare postgresql:// URL.
_url = get_settings().database_url
if _url.startswith("postgresql://"):
    _url = _url.replace("postgresql://", "postgresql+psycopg://", 1)
config.set_main_option("sqlalchemy.url", _url)

target_metadata = None


def run_migrations_offline() -> None:
    context.configure(
        url=config.get_main_option("sqlalchemy.url"),
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    connectable = engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )
    with connectable.connect() as connection:
        context.configure(connection=connection, target_metadata=target_metadata)
        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
