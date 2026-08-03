"""Phase 0 done-check: produce one message and consume it back.

Run with ``make smoke`` (or ``uv run python -m tidal.smoke``) against a running
``make up`` stack. Exits non-zero if the round trip fails.
"""

from __future__ import annotations

import json
import sys

from confluent_kafka import KafkaError

from tidal.config import get_settings
from tidal.kafka import ensure_topic, make_consumer, make_producer


def run_smoke() -> bool:
    settings = get_settings()
    ensure_topic(settings)

    marker = "evt-smoke-0"
    body = {"event_id": marker, "entity_id": "entity-smoke", "measure": "1"}
    producer = make_producer(settings)
    producer.produce(
        topic=settings.topic,
        key=b"entity-smoke",
        value=json.dumps(body).encode(),
    )
    producer.flush(10)

    consumer = make_consumer(settings, group="tidal-smoke")
    consumer.subscribe([settings.topic])
    try:
        deadline_polls = 30
        for _ in range(deadline_polls):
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
