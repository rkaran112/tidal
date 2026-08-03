"""Event generator — Phase 0 stub.

Phase 0 only needs a runnable entrypoint so the compose service and the smoke
test have something to call. The seeded PRNG, duplicate/late/reorder knobs and
``ground_truth.jsonl`` writer arrive in Phase 1.
"""

from __future__ import annotations

import json

from tidal.kafka import ensure_topic, make_producer


def produce_one(entity_id: str = "entity-0", measure: str = "1") -> None:
    """Produce a single well-formed event — used by the Phase 0 smoke test."""
    ensure_topic()
    producer = make_producer()
    payload = {"event_id": "evt-smoke-0", "entity_id": entity_id, "measure": measure}
    producer.produce(
        topic="events",
        key=entity_id.encode(),
        value=json.dumps(payload).encode(),
    )
    producer.flush(10)


def main() -> None:
    produce_one()
    print("generator: produced 1 smoke event")


if __name__ == "__main__":
    main()
