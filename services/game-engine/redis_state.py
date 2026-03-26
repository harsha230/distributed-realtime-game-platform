"""
Redis State Manager — All reads and writes to game state in Redis.

Centralizes Redis key patterns and provides typed access to game state.
Every game engine operation goes through this class.
"""

import json
import logging
import time

import redis.asyncio as aioredis

logger = logging.getLogger(__name__)


class RedisStateManager:
    def __init__(self, redis: aioredis.Redis):
        self.redis = redis

    # ── State ────────────────────────────────────────────────────────────

    async def get_state(self, room_id: str) -> dict:
        return await self.redis.hgetall(f"game:{room_id}:state")

    async def set_state(self, room_id: str, **fields):
        await self.redis.hset(f"game:{room_id}:state", mapping={
            k: str(v) for k, v in fields.items()
        })

    async def get_phase(self, room_id: str) -> str:
        return await self.redis.hget(f"game:{room_id}:state", "phase") or "LOBBY"

    # ── Scores ───────────────────────────────────────────────────────────

    async def add_score(self, room_id: str, player_id: str, points: int):
        await self.redis.zincrby(f"game:{room_id}:scores", points, player_id)

    async def get_leaderboard(self, room_id: str, top_n: int = 50) -> list:
        results = await self.redis.zrevrange(
            f"game:{room_id}:scores", 0, top_n - 1, withscores=True
        )
        return [{"player": p, "score": int(s), "rank": i + 1}
                for i, (p, s) in enumerate(results)]

    async def get_score(self, room_id: str, player_id: str) -> int:
        score = await self.redis.zscore(f"game:{room_id}:scores", player_id)
        return int(score) if score else 0

    # ── Players ──────────────────────────────────────────────────────────

    async def get_players(self, room_id: str) -> dict:
        raw = await self.redis.hgetall(f"game:{room_id}:players")
        return {k: json.loads(v) for k, v in raw.items()}

    async def get_online_players(self, room_id: str) -> dict:
        players = await self.get_players(room_id)
        return {pid: p for pid, p in players.items() if p.get("status") == "online"}

    async def get_player_count(self, room_id: str) -> int:
        return await self.redis.hlen(f"game:{room_id}:players")

    # ── Answers ──────────────────────────────────────────────────────────

    async def mark_answered(self, room_id: str, player_id: str):
        await self.redis.sadd(f"game:{room_id}:answered", player_id)

    async def has_answered(self, room_id: str, player_id: str) -> bool:
        return await self.redis.sismember(f"game:{room_id}:answered", player_id)

    async def get_answered_count(self, room_id: str) -> int:
        return await self.redis.scard(f"game:{room_id}:answered")

    async def clear_answered(self, room_id: str):
        await self.redis.delete(f"game:{room_id}:answered")

    # ── Timer ────────────────────────────────────────────────────────────

    async def set_timer(self, room_id: str, seconds: int):
        """Set a timer using Redis key expiry. When it expires,
        Redis keyspace notification triggers phase transition."""
        await self.redis.setex(f"game:{room_id}:timer", seconds, "active")

    async def cancel_timer(self, room_id: str):
        await self.redis.delete(f"game:{room_id}:timer")

    async def get_timer_ttl(self, room_id: str) -> int:
        ttl = await self.redis.ttl(f"game:{room_id}:timer")
        return max(0, ttl)

    # ── Pub/Sub Broadcast ────────────────────────────────────────────────

    async def publish_update(self, room_id: str, update: dict):
        """Publish state update to all gateway instances via Redis Pub/Sub."""
        update["room_id"] = room_id
        update["timestamp"] = time.time()
        channel = f"game:{room_id}:updates"
        payload = json.dumps(update)
        num_receivers = await self.redis.publish(channel, payload)
        logger.info(f"Published {update.get('type')} to {channel} ({num_receivers} receivers)")

    # ── Room Cleanup ─────────────────────────────────────────────────────

    async def cleanup_room(self, room_id: str):
        keys = [
            f"game:{room_id}:state",
            f"game:{room_id}:scores",
            f"game:{room_id}:players",
            f"game:{room_id}:answered",
            f"game:{room_id}:timer",
            f"game:{room_id}:questions",
        ]
        await self.redis.delete(*keys)
        await self.redis.hdel("lobby:rooms", room_id)
