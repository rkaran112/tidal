"""Phase 0 done-check: produce one message and consume it back.

Robust against a populated topic: the consumer manually assigns every partition
and seeks to the *end* before the marker is produced, so it only ever reads the
one new message rather than scanning history. Run with ``make smoke`` (or
``uv run python -m tidal.smoke``) against a running ``make up`` stack.
"""

from __future__ import annotations

import json
import sys
import uuid

from confluent_kafka import KafkaError, TopicPartition

from tidal.config import get_settings
from tidal.kafka import ensure_topic, make_consumer, make_producer


def run_smoke() -> bool:
    settings = get_settings()
    ensure_topic(settings)

    marker = f"evt-smoke-{uuid.uuid4()}"

    # Assign all partitions at their current end, so we read only what we produce next.
    consumer = make_consumer(settings, group=f"tidal-smoke-{uuid.uuid4()}")
    ends = [
        TopicPartition(
            settings.topic,
            p,
            consumer.get_watermark_offsets(TopicPartition(settings.topic, p), timeout=10)[1],
        )
        for p in range(settings.partitions)
    ]
    consumer.assign(ends)

    producer = make_producer(settings)
    body = {"event_id": marker, "entity_id": "entity-smoke", "measure": "1"}
    producer.produce(topic=settings.topic, key=b"entity-smoke", value=json.dumps(body).encode())
    producer.flush(10)

    try:
        for _ in range(30):
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            err = msg.error()
            if err is not None:
                if err.code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(f"consumer error: {err}")
            raw = msg.value()
            if raw is None:
                continue
            if json.loads(raw).get("event_id") == marker:
                return True
        return False
    finally:
        consumer.close()


def main() -> None:
    ok = run_smoke()
    if ok:
        print("smoke: OK — produced and consumed one message")
        sys.exit(0)
    print("smoke: FAILED — did not observe the message round trip", file=sys.stderr)
    sys.exit(1)


if __name__ == "__main__":
    main()
