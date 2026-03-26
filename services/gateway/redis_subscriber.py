"""
Redis Subscriber — Listens for game state updates via Redis Pub/Sub.

When a Game Engine Worker updates state, it publishes to Redis Pub/Sub.
ALL gateway instances receive the update and push it to their connected players.
This is how fan-out works across multiple WebSocket servers.

Also handles Redis Keyspace Notifications for timer expiry events.
"""

import asyncio
import json
import logging

import redis.asyncio as aioredis

logger = logging.getLogger(__name__)


class RedisSubscriber:
    def __init__(self, redis_url: str, connection_manager):
        self.redis_url = redis_url
        self.manager = connection_manager
        self.redis: aioredis.Redis = None
        self._pubsub: aioredis.client.PubSub = None
        self._subscribed_rooms: set = set()
        self._listener_task: asyncio.Task = None

    async def start(self):
        self.redis = aioredis.from_url(
            self.redis_url,
            decode_responses=True,
            max_connections=50,
        )
        self._pubsub = self.redis.pubsub()

        # Subscribe to ALL game update channels and keyspace notifications
        await self._pubsub.psubscribe(
            "game:*:updates",
            "__keyevent@0__:expired",
        )

        self._listener_task = asyncio.create_task(self._listen())
        logger.info("Redis subscriber started")

    async def stop(self):
        if self._listener_task:
            self._listener_task.cancel()
        if self._pubsub:
            await self._pubsub.unsubscribe()
            await self._pubsub.punsubscribe()
        if self.redis:
            await self.redis.close()
        logger.info("Redis subscriber stopped")

    async def subscribe_room(self, room_id: str):
        if room_id not in self._subscribed_rooms:
            channel = f"game:{room_id}:updates"
            await self._pubsub.subscribe(channel)
            self._subscribed_rooms.add(room_id)
            logger.info(f"Subscribed to {channel}")

    async def _listen(self):
        """Main listener loop — processes all Redis Pub/Sub messages."""
        try:
            async for message in self._pubsub.listen():
                if message["type"] not in ("message", "pmessage"):
                    continue

                channel = message["channel"]

                # Handle timer expiry notifications
                if channel == "__keyevent@0__:expired":
                    key = message["data"]
                    if key.startswith("game:") and key.endswith(":timer"):
                        room_id = key.split(":")[1]
                        await self._handle_timer_expiry(room_id)
                    continue

                # Handle game state updates
                if ":updates" in channel:
                    try:
                        data = json.loads(message["data"])
                        room_id = data.get("room_id")
                        if room_id:
                            await self.manager.broadcast(room_id, data)
                    except json.JSONDecodeError:
                        logger.warning(f"Invalid JSON on {channel}: {message['data']}")

        except asyncio.CancelledError:
            logger.info("Redis listener cancelled")
        except Exception as e:
            logger.error(f"Redis listener error: {e}")

    async def _handle_timer_expiry(self, room_id: str):
        """When a game timer expires, notify via Pub/Sub so game engine picks it up."""
        logger.info(f"Timer expired for {room_id}")
        await self.redis.publish(f"game:{room_id}:updates", json.dumps({
            "type": "timer.expired",
            "room_id": room_id,
        }))
