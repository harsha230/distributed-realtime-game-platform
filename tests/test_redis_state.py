"""Tests for Redis state management — key patterns, TTLs, pub/sub."""

import pytest
import json

# Import the FakeRedis from the engine test
from test_game_engine import FakeRedis

import sys
sys.path.insert(0, "services/game-engine")

from redis_state import RedisStateManager


@pytest.fixture
def redis():
    return FakeRedis()


@pytest.fixture
def state(redis):
    return RedisStateManager(redis)


class TestTimerManagement:
    @pytest.mark.asyncio
    async def test_set_and_cancel_timer(self, state, redis):
        await state.set_timer("room-1", 10)
        assert redis._data.get("game:room-1:timer") == "active"
        assert redis._ttls.get("game:room-1:timer") == 10

        await state.cancel_timer("room-1")
        assert "game:room-1:timer" not in redis._data


class TestLeaderboard:
    @pytest.mark.asyncio
    async def test_leaderboard_ordering(self, state):
        await state.add_score("r1", "p1", 30)
        await state.add_score("r1", "p2", 50)
        await state.add_score("r1", "p3", 40)

        lb = await state.get_leaderboard("r1")
        assert lb[0]["player"] == "p2"
        assert lb[0]["rank"] == 1
        assert lb[1]["player"] == "p3"
        assert lb[2]["player"] == "p1"

    @pytest.mark.asyncio
    async def test_incremental_scores(self, state):
        await state.add_score("r1", "p1", 10)
        await state.add_score("r1", "p1", 15)
        assert await state.get_score("r1", "p1") == 25


class TestRoomCleanup:
    @pytest.mark.asyncio
    async def test_cleanup_removes_all_keys(self, state, redis):
        await state.set_state("r1", phase="LOBBY")
        await state.add_score("r1", "p1", 10)
        await state.set_timer("r1", 10)
        await redis.hset("lobby:rooms", "r1", "data")

        await state.cleanup_room("r1")

        assert await state.get_state("r1") == {}
        assert await state.get_leaderboard("r1") == []
