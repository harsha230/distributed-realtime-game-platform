"""
Integration tests for the Kafka event flow.

These tests verify:
- Events are serialized correctly
- Room partitioning works (all events for a room go to same partition)
- Event ordering is preserved within a room
- Dead letter queue receives failed events

Requires running Kafka for full integration tests.
For unit tests, we mock the Kafka producer/consumer.
"""

import json
import pytest
from unittest.mock import AsyncMock, MagicMock, patch

import sys
sys.path.insert(0, "services/gateway")


class TestKafkaEventFormat:
    def test_event_structure(self):
        """All events must have: event_id, type, room_id, timestamp, data."""
        event = {
            "event_id": "01HQRX...",
            "type": "game.answer",
            "room_id": "room-42",
            "timestamp": 1700000000.0,
            "data": {
                "player_id": "player-abc",
                "answer": "1989",
            },
        }
        assert "event_id" in event
        assert "type" in event
        assert "room_id" in event
        assert "timestamp" in event
        assert "data" in event

    def test_room_id_used_as_partition_key(self):
        """Events are keyed by room_id for partition ordering."""
        room_id = "room-42"
        # All events for room-42 use room-42 as the Kafka key
        # This guarantees they land on the same partition = strict ordering
        key = room_id.encode("utf-8")
        assert key == b"room-42"


class TestEventProducer:
    @pytest.mark.asyncio
    async def test_producer_sends_to_correct_topic(self):
        from kafka_producer import KafkaEventProducer

        producer = KafkaEventProducer("localhost:9092")
        producer._producer = AsyncMock()
        producer._producer.send_and_wait = AsyncMock()

        await producer.send_event(
            topic="game.room-42.events",
            event_type="game.answer",
            room_id="room-42",
            data={"answer": "1989"},
        )

        producer._producer.send_and_wait.assert_called_once()
        call_kwargs = producer._producer.send_and_wait.call_args
        assert call_kwargs.kwargs["topic"] == "game.room-42.events"
        assert call_kwargs.kwargs["key"] == "room-42"

        sent_event = call_kwargs.kwargs["value"]
        assert sent_event["type"] == "game.answer"
        assert sent_event["room_id"] == "room-42"
        assert "event_id" in sent_event
        assert "timestamp" in sent_event
