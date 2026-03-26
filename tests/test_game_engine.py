"""
Tests for the game engine — verifies game state machine transitions,
scoring logic, and edge cases.

Run: pytest tests/ -v
"""

import asyncio
import json
import pytest
from unittest.mock import AsyncMock, MagicMock, patch

import sys
sys.path.insert(0, "services/game-engine")
sys.path.insert(0, "services/game-engine/games")


class FakeRedis:
    """In-memory Redis mock for testing."""

    def __init__(self):
        self._data = {}
        self._sets = {}
        self._hashes = {}
        self._sorted_sets = {}
        self._ttls = {}
        self._published = []

    async def get(self, key):
        return self._data.get(key)

    async def set(self, key, value):
        self._data[key] = value

    async def setex(self, key, ttl, value):
        self._data[key] = value
        self._ttls[key] = ttl

    async def delete(self, *keys):
        for k in keys:
            self._data.pop(k, None)
            self._sets.pop(k, None)
            self._hashes.pop(k, None)
            self._sorted_sets.pop(k, None)

    async def ttl(self, key):
        return self._ttls.get(key, -2)

    # Hash operations
    async def hset(self, key, field=None, value=None, mapping=None):
        if key not in self._hashes:
            self._hashes[key] = {}
        if mapping:
            self._hashes[key].update(mapping)
        elif field is not None:
            self._hashes[key][field] = value

    async def hget(self, key, field):
        return self._hashes.get(key, {}).get(field)

    async def hgetall(self, key):
        return dict(self._hashes.get(key, {}))

    async def hdel(self, key, field):
        if key in self._hashes:
            self._hashes[key].pop(field, None)

    async def hlen(self, key):
        return len(self._hashes.get(key, {}))

    # Set operations
    async def sadd(self, key, *members):
        if key not in self._sets:
            self._sets[key] = set()
        self._sets[key].update(members)

    async def sismember(self, key, member):
        return member in self._sets.get(key, set())

    async def scard(self, key):
        return len(self._sets.get(key, set()))

    # Sorted set operations
    async def zincrby(self, key, amount, member):
        if key not in self._sorted_sets:
            self._sorted_sets[key] = {}
        self._sorted_sets[key][member] = self._sorted_sets[key].get(member, 0) + amount

    async def zscore(self, key, member):
        return self._sorted_sets.get(key, {}).get(member)

    async def zrevrange(self, key, start, stop, withscores=False):
        ss = self._sorted_sets.get(key, {})
        sorted_items = sorted(ss.items(), key=lambda x: x[1], reverse=True)
        sliced = sorted_items[start:stop + 1 if stop >= 0 else None]
        if withscores:
            return [(m, s) for m, s in sliced]
        return [m for m, s in sliced]

    # Pub/Sub
    async def publish(self, channel, message):
        self._published.append((channel, message))

    def pubsub(self):
        return MagicMock()


@pytest.fixture
def redis():
    return FakeRedis()


@pytest.fixture
def state_manager(redis):
    from redis_state import RedisStateManager
    return RedisStateManager(redis)


@pytest.fixture
def trivia_game(state_manager):
    from games.trivia import TriviaGame
    return TriviaGame(state_manager)


class TestRedisStateManager:
    @pytest.mark.asyncio
    async def test_set_and_get_state(self, state_manager):
        await state_manager.set_state("room-1", phase="LOBBY", game_type="trivia")
        state = await state_manager.get_state("room-1")
        assert state["phase"] == "LOBBY"
        assert state["game_type"] == "trivia"

    @pytest.mark.asyncio
    async def test_scores(self, state_manager):
        await state_manager.add_score("room-1", "player-a", 10)
        await state_manager.add_score("room-1", "player-b", 15)
        await state_manager.add_score("room-1", "player-a", 5)

        score = await state_manager.get_score("room-1", "player-a")
        assert score == 15

        lb = await state_manager.get_leaderboard("room-1")
        assert lb[0]["player"] == "player-b"
        assert lb[0]["score"] == 15
        assert lb[1]["player"] == "player-a"
        assert lb[1]["score"] == 15

    @pytest.mark.asyncio
    async def test_answered_tracking(self, state_manager):
        assert not await state_manager.has_answered("room-1", "p1")
        await state_manager.mark_answered("room-1", "p1")
        assert await state_manager.has_answered("room-1", "p1")
        assert await state_manager.get_answered_count("room-1") == 1
        await state_manager.clear_answered("room-1")
        assert await state_manager.get_answered_count("room-1") == 0

    @pytest.mark.asyncio
    async def test_publish_update(self, state_manager, redis):
        await state_manager.publish_update("room-1", {"type": "test"})
        assert len(redis._published) == 1
        channel, data = redis._published[0]
        assert channel == "game:room-1:updates"
        parsed = json.loads(data)
        assert parsed["type"] == "test"
        assert parsed["room_id"] == "room-1"


class TestTriviaGame:
    @pytest.mark.asyncio
    async def test_start_game(self, trivia_game, state_manager, redis):
        # Setup: room with 2 players
        await redis.hset("game:room-1:players", "p1", json.dumps({"name": "Alice", "status": "online"}))
        await redis.hset("game:room-1:players", "p2", json.dumps({"name": "Bob", "status": "online"}))
        await state_manager.set_state("room-1", phase="LOBBY", game_type="trivia")

        await trivia_game.start("room-1", {"total_questions": 5})

        state = await state_manager.get_state("room-1")
        assert state["phase"] == "COUNTDOWN"
        assert state["total_questions"] == "5"

    @pytest.mark.asyncio
    async def test_correct_answer_scores_points(self, trivia_game, state_manager, redis):
        # Setup a question in progress
        await redis.hset("game:room-1:players", "p1", json.dumps({"name": "Alice", "status": "online"}))
        await state_manager.set_state(
            room_id="room-1",
            phase="QUESTION",
            current_answer="1989",
            question_start_time="0",
            game_type="trivia",
        )
        await state_manager.add_score("room-1", "p1", 0)

        await trivia_game.handle_answer("room-1", {
            "player_id": "p1",
            "player_name": "Alice",
            "answer": "1989",
        })

        score = await state_manager.get_score("room-1", "p1")
        assert score >= 10  # Base 10 + possible speed bonus

    @pytest.mark.asyncio
    async def test_wrong_answer_no_points(self, trivia_game, state_manager, redis):
        await redis.hset("game:room-1:players", "p1", json.dumps({"name": "Alice", "status": "online"}))
        await state_manager.set_state(
            room_id="room-1",
            phase="QUESTION",
            current_answer="1989",
            question_start_time="0",
            game_type="trivia",
        )
        await state_manager.add_score("room-1", "p1", 0)

        await trivia_game.handle_answer("room-1", {
            "player_id": "p1",
            "player_name": "Alice",
            "answer": "2000",
        })

        score = await state_manager.get_score("room-1", "p1")
        assert score == 0

    @pytest.mark.asyncio
    async def test_duplicate_answer_ignored(self, trivia_game, state_manager, redis):
        await redis.hset("game:room-1:players", "p1", json.dumps({"name": "Alice", "status": "online"}))
        await state_manager.set_state(
            room_id="room-1",
            phase="QUESTION",
            current_answer="1989",
            question_start_time="0",
            game_type="trivia",
        )
        await state_manager.add_score("room-1", "p1", 0)

        await trivia_game.handle_answer("room-1", {"player_id": "p1", "player_name": "Alice", "answer": "1989"})
        score_after_first = await state_manager.get_score("room-1", "p1")

        await trivia_game.handle_answer("room-1", {"player_id": "p1", "player_name": "Alice", "answer": "1989"})
        score_after_second = await state_manager.get_score("room-1", "p1")

        assert score_after_first == score_after_second

    @pytest.mark.asyncio
    async def test_answer_in_wrong_phase_ignored(self, trivia_game, state_manager, redis):
        await state_manager.set_state(room_id="room-1", phase="REVEAL", game_type="trivia")

        await trivia_game.handle_answer("room-1", {"player_id": "p1", "player_name": "Alice", "answer": "1989"})

        assert not await state_manager.has_answered("room-1", "p1")
