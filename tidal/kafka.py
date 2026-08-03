"""confluent-kafka helpers.

confluent-kafka (librdkafka) is used rather than kafka-python because Phase 2
needs reliable manual offset control: ``enable.auto.commit=false``, explicit
partition assignment and ``seek()`` to an offset we store in Postgres. We never
rely on Kafka's own committed offsets.
"""

from __future__ import annotations

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic  # type: ignore[attr-defined]

from tidal.config import Settings, get_settings


def make_producer(settings: Settings | None = None) -> Producer:
    settings = settings or get_settings()
    return Producer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 5,
        }
    )


def make_consumer(settings: Settings | None = None, *, group: str | None = None) -> Consumer:
    settings = settings or get_settings()
    return Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "group.id": group or settings.consumer_group,
            "enable.auto.commit": False,  # Phase 2: offsets live in Postgres, not here.
            "auto.offset.reset": "earliest",
        }
    )


def ensure_topic(settings: Settings | None = None) -> None:
    """Create the events topic (idempotent) with the configured partition count."""
    settings = settings or get_settings()
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
    existing = admin.list_topics(timeout=10).topics
    if settings.topic in existing:
        return
    fut = admin.create_topics(
        [NewTopic(settings.topic, num_partitions=settings.partitions, replication_factor=1)]
    )
    fut[settings.topic].result()
