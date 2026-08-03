"""Sink consumer — Phase 0 stub.

The real batch loop (transactional offsets, dedupe upsert, watermark update,
compensating merge) is built in Phases 2-5. Phase 0 provides a runnable
entrypoint and a minimal poll so the compose service starts cleanly.
"""

from __future__ import annotations

from confluent_kafka import KafkaError, Message

from tidal.config import get_settings
from tidal.kafka import ensure_topic, make_consumer


def poll_once(timeout: float = 5.0) -> Message | None:
    """Subscribe, poll for a single message, return it (or None). Used by the smoke test."""
    settings = get_settings()
    ensure_topic(settings)
    consumer = make_consumer(settings)
    consumer.subscribe([settings.topic])
    try:
        msg = consumer.poll(timeout)
        if msg is None:
            return None
        err = msg.error()
        if err is not None:
            if err.code() == KafkaError._PARTITION_EOF:
                return None
            raise RuntimeError(f"consumer error: {err}")
        return msg
    finally:
        consumer.close()


def main() -> None:
    msg = poll_once()
    if msg is None:
        print("consumer: no message")
    else:
        print(f"consumer: got message at offset {msg.offset()}: {msg.value()!r}")


if __name__ == "__main__":
    main()
