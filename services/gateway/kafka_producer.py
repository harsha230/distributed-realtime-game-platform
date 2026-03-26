"""
Kafka Event Producer — Publishes player actions to Kafka topics.

Key design decisions:
- Events are keyed by room_id so all events for one room land on the same partition.
  This guarantees strict ordering per room — critical for game logic.
- Events include a server-side timestamp and ULID for deduplication.
- The producer uses acks=all for durability (no lost events).
"""

import json
import logging
import time

from aiokafka import AIOKafkaProducer
from ulid import ULID

logger = logging.getLogger(__name__)


class KafkaEventProducer:
    def __init__(self, bootstrap_servers: str):
        self.bootstrap_servers = bootstrap_servers
        self._producer: AIOKafkaProducer = None

    async def start(self):
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            acks="all",
            retry_backoff_ms=100,
            request_timeout_ms=10000,
        )
        await self._producer.start()
        logger.info("Kafka producer started")

    async def stop(self):
        if self._producer:
            await self._producer.stop()
            logger.info("Kafka producer stopped")

    async def send_event(
        self,
        topic: str,
        event_type: str,
        room_id: str,
        data: dict,
    ):
        event = {
            "event_id": str(ULID()),
            "type": event_type,
            "room_id": room_id,
            "timestamp": time.time(),
            "data": data,
        }

        await self._producer.send_and_wait(
            topic=topic,
            key=room_id,  # Partition by room for ordering
            value=event,
        )

        logger.debug(f"Published {event_type} to {topic} [{room_id}]")
        return event["event_id"]
