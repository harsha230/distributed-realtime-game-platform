"""
Game Engine — Core game state machine and logic dispatcher.

Handles state transitions and delegates to game-specific logic.
All state reads/writes go through RedisStateManager.
All broadcasts go through Redis Pub/Sub → Gateway → Browser.
"""

import asyncio
import json
import logging

from redis_state import RedisStateManager
from games.trivia import TriviaGame
from games.word_chain import WordChainGame
from games.mafia import MafiaGame

logger = logging.getLogger(__name__)


class GameEngine:
    def __init__(self, state: RedisStateManager):
        self.state = state
        self.trivia = TriviaGame(state)
        self.word_chain = WordChainGame(state)
        self.mafia = MafiaGame(state)

    def _get_game(self, game_type: str):
        games = {
            "trivia": self.trivia,
            "word_chain": self.word_chain,
            "mafia": self.mafia,
        }
        return games.get(game_type)

    # ── Player Events ────────────────────────────────────────────────────

    async def handle_player_join(self, room_id: str, data: dict):
        player_id = data["player_id"]
        name = data.get("name", player_id)
        player_count = await self.state.get_player_count(room_id)

        await self.state.publish_update(room_id, {
            "type": "player.joined",
            "player_id": player_id,
            "name": name,
            "player_count": player_count,
        })

    async def handle_player_disconnect(self, room_id: str, data: dict):
        player_id = data["player_id"]
        name = data.get("name", player_id)

        phase = await self.state.get_phase(room_id)
        online = await self.state.get_online_players(room_id)

        # If all players disconnected, clean up the room after a delay
        if not online:
            logger.info(f"All players left {room_id}, scheduling cleanup")
            await self.state.set_state(room_id, status="abandoned")

        await self.state.publish_update(room_id, {
            "type": "player.disconnected",
            "player_id": player_id,
            "name": name,
        })

    async def handle_player_reconnect(self, room_id: str, data: dict):
        """Send full state sync to reconnecting player."""
        player_id = data["player_id"]
        state = await self.state.get_state(room_id)
        leaderboard = await self.state.get_leaderboard(room_id)

        await self.state.publish_update(room_id, {
            "type": "state.sync",
            "target_player": player_id,
            "state": state,
            "leaderboard": leaderboard,
        })

    # ── Game Lifecycle ───────────────────────────────────────────────────

    async def start_game(self, room_id: str, data: dict):
        state = await self.state.get_state(room_id)
        game_type = state.get("game_type", "trivia")
        game = self._get_game(game_type)

        if not game:
            logger.error(f"Unknown game type: {game_type}")
            return

        logger.info(f"Starting {game_type} game in {room_id}")
        await game.start(room_id, data)

    async def handle_answer(self, room_id: str, data: dict):
        state = await self.state.get_state(room_id)
        game_type = state.get("game_type", "trivia")
        game = self._get_game(game_type)
        if game:
            await game.handle_answer(room_id, data)

    async def handle_vote(self, room_id: str, data: dict):
        state = await self.state.get_state(room_id)
        game_type = state.get("game_type", "trivia")
        game = self._get_game(game_type)
        if game and hasattr(game, "handle_vote"):
            await game.handle_vote(room_id, data)

    async def handle_word(self, room_id: str, data: dict):
        state = await self.state.get_state(room_id)
        game = self._get_game("word_chain")
        if game:
            await game.handle_word(room_id, data)

    async def handle_timer_expiry(self, room_id: str):
        state = await self.state.get_state(room_id)
        game_type = state.get("game_type", "trivia")
        phase = state.get("phase", "LOBBY")

        game = self._get_game(game_type)
        if game:
            await game.handle_timer_expiry(room_id, phase)
