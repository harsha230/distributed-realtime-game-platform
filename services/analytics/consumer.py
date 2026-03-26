"""
Analytics Consumer — Tracks platform-wide metrics and per-game stats.

Consumes ALL events independently from the game engine. If this
consumer falls behind, gameplay is unaffected — it catches up at its
own pace (independent Kafka consumer group).

Metrics tracked:
  - Active rooms/games
  - Events per second
  - Average game duration
  - Player activity
  - Popular game types
"""

import asyncio
import json
import logging
import os
import re
import signal
import time

import redis.asyncio as aioredis
from aiokafka import AIOKafkaConsumer

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")


class AnalyticsConsumer:
    def __init__(self):
        self.consumer: AIOKafkaConsumer = None
        self.redis: aioredis.Redis = None
        self._running = True
        self._event_count = 0
        self._last_report = time.time()

    async def start(self):
        logger.info("Starting Analytics Consumer")

        self.redis = aioredis.from_url(REDIS_URL, decode_responses=True)

        self.consumer = AIOKafkaConsumer(
            bootstrap_servers=KAFKA_SERVERS,
            group_id="analytics-consumer",
            auto_offset_reset="earliest",
            enable_auto_commit=True,
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        )

        self.consumer.subscribe(pattern=re.compile(r"game\..*"))
        await self.consumer.start()
        logger.info("Analytics Consumer ready")

        # Periodic metrics reporter
        asyncio.create_task(self._report_metrics())

        try:
            async for msg in self.consumer:
                if not self._running:
                    break
                try:
                    await self._process(msg.value)
                    self._event_count += 1
                except Exception as e:
                    logger.error(f"Analytics error: {e}")
        finally:
            await self.consumer.stop()
            await self.redis.close()

    async def _process(self, event: dict):
        event_type = event.get("type", "")
        room_id = event.get("room_id", "")

        # Track event counts by type
        await self.redis.hincrby("analytics:event_counts", event_type, 1)

        # Track active rooms
        if event_type == "room.created":
            await self.redis.sadd("analytics:active_rooms", room_id)
        elif event_type == "game.over":
            await self.redis.srem("analytics:active_rooms", room_id)

        # Track unique players
        data = event.get("data", {})
        player_id = data.get("player_id")
        if player_id:
            await self.redis.pfadd("analytics:unique_players", player_id)
            await self.redis.pfadd(f"analytics:unique_players:{_today()}", player_id)

        # Track games completed
        if event_type == "game.over":
            game_type = data.get("game_type", "unknown")
            await self.redis.hincrby("analytics:games_completed", game_type, 1)

    async def _report_metrics(self):
        while self._running:
            await asyncio.sleep(30)
            elapsed = time.time() - self._last_report
            eps = self._event_count / elapsed if elapsed > 0 else 0

            active_rooms = await self.redis.scard("analytics:active_rooms")
            total_players = await self.redis.pfcount("analytics:unique_players")

            await self.redis.hset("analytics:live", mapping={
                "events_per_second": f"{eps:.1f}",
                "active_rooms": str(active_rooms),
                "total_unique_players": str(total_players),
                "last_updated": str(time.time()),
            })

            logger.info(f"Analytics: {eps:.1f} events/s | {active_rooms} active rooms | {total_players} total players")
            self._event_count = 0
            self._last_report = time.time()

    def shutdown(self):
        self._running = False


def _today():
    from datetime import date
    return date.today().isoformat()


async def main():
    consumer = AnalyticsConsumer()
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, consumer.shutdown)
    await consumer.start()


if __name__ == "__main__":
    asyncio.run(main())
