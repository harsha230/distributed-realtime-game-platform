"""
Game Engine Consumer — Reads events from Kafka, runs game logic, updates Redis.

This is the core game logic processor. It:
1. Consumes events from Kafka game topics
2. Loads current state from Redis
3. Runs the appropriate game logic (trivia, word chain, mafia)
4. Updates state in Redis
5. Publishes state changes via Redis Pub/Sub

Crash recovery: If this consumer dies, a new instance reads from Kafka
where the old one left off (consumer group offset tracking) and rebuilds
state from Redis. Zero data loss.
"""

import asyncio
import json
import logging
import os
import re
import signal
import uuid

from aiokafka import AIOKafkaConsumer
import redis.asyncio as aioredis

from engine import GameEngine
from redis_state import RedisStateManager

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
CONSUMER_GROUP = "game-engine-workers"
WORKER_ID = f"engine-{uuid.uuid4().hex[:8]}"


class GameEngineConsumer:
    def __init__(self):
        self.redis: aioredis.Redis = None
        self.consumer: AIOKafkaConsumer = None
        self.state_manager: RedisStateManager = None
        self.engine: GameEngine = None
        self._running = True

    async def start(self):
        logger.info(f"Starting Game Engine Worker [{WORKER_ID}]")

        self.redis = aioredis.from_url(REDIS_URL, decode_responses=True)
        self.state_manager = RedisStateManager(self.redis)
        self.engine = GameEngine(self.state_manager)

        self.consumer = AIOKafkaConsumer(
            bootstrap_servers=KAFKA_SERVERS,
            group_id=CONSUMER_GROUP,
            auto_offset_reset="earliest",
            enable_auto_commit=True,
            auto_commit_interval_ms=1000,
            metadata_max_age_ms=5000,  # Discover new topics every 5s (default 5min)
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            key_deserializer=lambda k: k.decode("utf-8") if k else None,
        )

        # Subscribe to game event topics using pattern
        self.consumer.subscribe(pattern=re.compile(r"game\..*\.events"))

        await self.consumer.start()
        logger.info(f"Worker [{WORKER_ID}] consuming from Kafka")

        # Also listen for timer expiry via Redis keyspace notifications
        asyncio.create_task(self._listen_timer_expiry())

        try:
            async for msg in self.consumer:
                if not self._running:
                    break
                try:
                    await self._process_event(msg.value)
                except Exception as e:
                    logger.error(f"Error processing event: {e}", exc_info=True)
                    # Send to dead letter queue
                    await self._send_to_dlq(msg.value, str(e))
        finally:
            await self.consumer.stop()
            await self.redis.close()

    async def _process_event(self, event: dict):
        event_type = event.get("type")
        room_id = event.get("room_id")
        data = event.get("data", {})

        logger.info(f"[{WORKER_ID}] Processing {event_type} for {room_id}")

        if event_type == "room.created":
            pass  # Room already set up by gateway

        elif event_type == "player.joined":
            await self.engine.handle_player_join(room_id, data)

        elif event_type == "player.disconnected":
            await self.engine.handle_player_disconnect(room_id, data)

        elif event_type == "game.start":
            await self.engine.start_game(room_id, data)

        elif event_type == "game.answer":
            await self.engine.handle_answer(room_id, data)

        elif event_type == "game.vote":
            await self.engine.handle_vote(room_id, data)

        elif event_type == "game.word":
            await self.engine.handle_word(room_id, data)

        elif event_type == "player.reconnected":
            await self.engine.handle_player_reconnect(room_id, data)

        else:
            logger.debug(f"Unhandled event type: {event_type}")

    async def _listen_timer_expiry(self):
        """Listen for Redis key expiry events to trigger phase transitions."""
        pubsub = self.redis.pubsub()
        await pubsub.psubscribe("__keyevent@0__:expired")

        async for message in pubsub.listen():
            if message["type"] != "pmessage":
                continue
            key = message["data"]
            if key.startswith("game:") and key.endswith(":timer"):
                room_id = key.split(":")[1]
                logger.info(f"Timer expired for {room_id}")
                await self.engine.handle_timer_expiry(room_id)

    async def _send_to_dlq(self, event: dict, error: str):
        """Send failed events to dead letter queue via Redis list."""
        await self.redis.lpush("game:dlq", json.dumps({
            "event": event,
            "error": error,
            "worker": WORKER_ID,
        }))

    def shutdown(self):
        self._running = False


async def main():
    consumer = GameEngineConsumer()

    loop = asyncio.get_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, consumer.shutdown)

    await consumer.start()


if __name__ == "__main__":
    asyncio.run(main())
