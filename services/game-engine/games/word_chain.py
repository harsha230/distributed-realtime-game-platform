"""
Word Chain Game — Players take turns typing words where each word must
start with the last letter of the previous word.

Example: Apple → Elephant → Tiger → Rooster

Distributed challenge: Strict turn ordering. If two players submit at
the exact same millisecond, Kafka's ordered partition ensures only the
first one is accepted.

State Machine:
  LOBBY → COUNTDOWN (3s) → PLAYING (turn-based, 15s per turn) → GAME_OVER

Scoring:
  - Valid word: word length in points (longer words = more points)
  - Invalid word or timeout: player is eliminated
  - Last player standing wins
"""

import json
import logging

from redis_state import RedisStateManager

logger = logging.getLogger(__name__)

# Basic word validation — in production, use a dictionary API
VALID_WORDS = None  # Loaded lazily


class WordChainGame:
    def __init__(self, state: RedisStateManager):
        self.state = state

    async def start(self, room_id: str, data: dict):
        players = await self.state.get_online_players(room_id)
        player_ids = list(players.keys())

        if len(player_ids) < 2:
            await self.state.publish_update(room_id, {
                "type": "game.error",
                "message": "Need at least 2 players to start Word Chain",
            })
            return

        # Store turn order and active players
        await self.state.redis.set(
            f"game:{room_id}:turn_order",
            json.dumps(player_ids),
        )
        await self.state.redis.set(
            f"game:{room_id}:active_players",
            json.dumps(player_ids),
        )
        await self.state.redis.set(f"game:{room_id}:used_words", json.dumps([]))

        # Initialize scores
        for pid in player_ids:
            await self.state.add_score(room_id, pid, 0)

        await self.state.set_state(
            room_id,
            phase="COUNTDOWN",
            game_type="word_chain",
            current_turn=0,
            last_word="",
            last_letter="",
            round_number=1,
        )

        await self.state.publish_update(room_id, {
            "type": "game.countdown",
            "seconds": 3,
            "game_type": "word_chain",
            "turn_order": player_ids,
        })

        await self.state.set_timer(room_id, 3)

    async def _start_turn(self, room_id: str):
        state = await self.state.get_state(room_id)
        turn_idx = int(state.get("current_turn", 0))

        raw = await self.state.redis.get(f"game:{room_id}:active_players")
        active = json.loads(raw)

        if len(active) <= 1:
            await self._end_game(room_id)
            return

        current_player = active[turn_idx % len(active)]
        players = await self.state.get_players(room_id)
        player_name = players.get(current_player, {}).get("name", current_player)
        last_letter = state.get("last_letter", "")

        await self.state.set_state(room_id, phase="PLAYING", waiting_for=current_player)

        await self.state.publish_update(room_id, {
            "type": "game.turn",
            "player_id": current_player,
            "player_name": player_name,
            "last_letter": last_letter,
            "time_limit": 15,
            "hint": f"Type a word starting with '{last_letter.upper()}'" if last_letter else "Type any word to start!",
        })

        await self.state.set_timer(room_id, 15)

    async def handle_word(self, room_id: str, data: dict):
        player_id = data.get("player_id")
        player_name = data.get("player_name", player_id)
        word = data.get("word", "").lower().strip()

        state = await self.state.get_state(room_id)
        if state.get("phase") != "PLAYING":
            return

        # Only the current player can submit
        if state.get("waiting_for") != player_id:
            return

        await self.state.cancel_timer(room_id)

        last_letter = state.get("last_letter", "")
        raw_used = await self.state.redis.get(f"game:{room_id}:used_words")
        used_words = json.loads(raw_used) if raw_used else []

        # Validate word
        error = None
        if len(word) < 2:
            error = "Word must be at least 2 characters"
        elif last_letter and not word.startswith(last_letter):
            error = f"Word must start with '{last_letter.upper()}'"
        elif word in used_words:
            error = f"'{word}' was already used!"

        if error:
            await self._eliminate_player(room_id, player_id, player_name, error)
            return

        # Valid word — score it
        points = len(word)
        await self.state.add_score(room_id, player_id, points)
        used_words.append(word)
        await self.state.redis.set(f"game:{room_id}:used_words", json.dumps(used_words))

        new_last_letter = word[-1]
        turn_idx = int(state.get("current_turn", 0)) + 1
        await self.state.set_state(
            room_id,
            last_word=word,
            last_letter=new_last_letter,
            current_turn=turn_idx,
        )

        leaderboard = await self.state.get_leaderboard(room_id)
        await self.state.publish_update(room_id, {
            "type": "game.word_accepted",
            "player_id": player_id,
            "player_name": player_name,
            "word": word,
            "points": points,
            "next_letter": new_last_letter,
            "leaderboard": leaderboard,
        })

        await self._start_turn(room_id)

    async def _eliminate_player(self, room_id: str, player_id: str, name: str, reason: str):
        raw = await self.state.redis.get(f"game:{room_id}:active_players")
        active = json.loads(raw)
        if player_id in active:
            active.remove(player_id)
        await self.state.redis.set(f"game:{room_id}:active_players", json.dumps(active))

        await self.state.publish_update(room_id, {
            "type": "game.player_eliminated",
            "player_id": player_id,
            "player_name": name,
            "reason": reason,
            "remaining": len(active),
        })

        if len(active) <= 1:
            await self._end_game(room_id)
        else:
            state = await self.state.get_state(room_id)
            turn_idx = int(state.get("current_turn", 0))
            # Adjust turn index since a player was removed
            await self.state.set_state(room_id, current_turn=turn_idx % len(active))
            await self._start_turn(room_id)

    async def _end_game(self, room_id: str):
        leaderboard = await self.state.get_leaderboard(room_id)
        await self.state.set_state(room_id, phase="GAME_OVER")
        await self.state.cancel_timer(room_id)

        winner = leaderboard[0] if leaderboard else None
        await self.state.publish_update(room_id, {
            "type": "game.over",
            "leaderboard": leaderboard,
            "winner": winner,
            "game_type": "word_chain",
        })

        await self.state.redis.hdel("lobby:rooms", room_id)

    async def handle_timer_expiry(self, room_id: str, phase: str):
        if phase == "COUNTDOWN":
            await self._start_turn(room_id)
        elif phase == "PLAYING":
            state = await self.state.get_state(room_id)
            waiting_for = state.get("waiting_for")
            if waiting_for:
                players = await self.state.get_players(room_id)
                name = players.get(waiting_for, {}).get("name", waiting_for)
                await self._eliminate_player(room_id, waiting_for, name, "Time's up!")

    async def handle_answer(self, room_id: str, data: dict):
        # Word chain uses handle_word, but route answer events there too
        data["word"] = data.get("answer", "")
        await self.handle_word(room_id, data)
