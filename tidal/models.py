"""The event as it appears at the sink boundary — a Kafka coordinate plus the
decoded payload. Kept separate from the generator's ``LogicalEvent`` because the
sink additionally needs ``partition``/``offset`` (the dedupe/replay key) that
only exist once a message has been assigned a position in the log.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from confluent_kafka import Message


@dataclass(frozen=True)
class SinkEvent:
    source_id: str  # topic
    partition: int
    offset: int
    event_id: str
    entity_id: str
    event_time: datetime
    measure: Decimal
    produced_at: float | None = None  # wall-clock at produce time; only the benchmark sets it

    @property
    def day(self) -> datetime.date:  # type: ignore[valid-type]
        return self.event_time.date()


def parse_message(topic: str, msg: Message) -> SinkEvent:
    raw = msg.value()
    if raw is None:
        raise ValueError("message has no value")
    body = json.loads(raw)
    partition, offset = msg.partition(), msg.offset()
    if partition is None or offset is None:
        raise ValueError("message has no partition/offset assigned")
    return SinkEvent(
        source_id=topic,
        partition=partition,
        offset=offset,
        event_id=body["event_id"],
        entity_id=body["entity_id"],
        event_time=datetime.fromisoformat(body["event_time"]),
        measure=Decimal(body["measure"]),
        produced_at=body.get("produced_at"),
    )
