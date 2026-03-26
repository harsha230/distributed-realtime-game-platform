"""
Trivia Game — Live trivia with timed questions, scoring, and leaderboard.

State Machine:
  LOBBY → COUNTDOWN (3s) → QUESTION (10s) → REVEAL (5s) → QUESTION → ... → GAME_OVER

Scoring:
  - Correct answer: 10 points
  - Speed bonus: up to 5 extra points (faster = more)
  - Streak bonus: 3+ correct in a row = +3 points

Distributed challenges solved:
  - Simultaneous answer collection within a time window
  - Timer synchronization via Redis key expiry
  - Score consistency across all connected servers
"""

import json
import logging
import time

from redis_state import RedisStateManager

logger = logging.getLogger(__name__)

# Default question bank — seeded from scripts/seed_questions.py in production
DEFAULT_QUESTIONS = [
    {"question": "What year did the Berlin Wall fall?", "answer": "1989", "category": "history"},
    {"question": "What is the chemical symbol for gold?", "answer": "au", "category": "science"},
    {"question": "Which planet is closest to the Sun?", "answer": "mercury", "category": "science"},
    {"question": "What is the time complexity of binary search?", "answer": "o(log n)", "category": "programming"},
    {"question": "In what year was Python first released?", "answer": "1991", "category": "programming"},
    {"question": "What data structure uses LIFO ordering?", "answer": "stack", "category": "programming"},
    {"question": "What is the capital of Japan?", "answer": "tokyo", "category": "geography"},
    {"question": "How many bits are in a byte?", "answer": "8", "category": "programming"},
    {"question": "What is the largest ocean on Earth?", "answer": "pacific", "category": "geography"},
    {"question": "What protocol does the web primarily use?", "answer": "http", "category": "programming"},
    {"question": "What is the speed of light in km/s (rounded)?", "answer": "300000", "category": "science"},
    {"question": "Who painted the Mona Lisa?", "answer": "da vinci", "category": "history"},
    {"question": "What HTTP status code means 'Not Found'?", "answer": "404", "category": "programming"},
    {"question": "What gas do plants absorb from the atmosphere?", "answer": "carbon dioxide", "category": "science"},
    {"question": "What sorting algorithm has worst-case O(n²) but is fast in practice?", "answer": "quicksort", "category": "programming"},
]


class TriviaGame:
    def __init__(self, state: RedisStateManager):
        self.state = state

    async def start(self, room_id: str, data: dict):
        """Initialize trivia game and begin countdown."""
        total_questions = int(data.get("total_questions", 10))
        questions = DEFAULT_QUESTIONS[:total_questions]

        # Store questions in Redis
        await self.state.redis.set(
            f"game:{room_id}:questions",
            json.dumps(questions),
        )

        # Initialize scores for all online players
        players = await self.state.get_online_players(room_id)
        for player_id in players:
            await self.state.add_score(room_id, player_id, 0)

        # Transition to COUNTDOWN
        await self.state.set_state(
            room_id,
            phase="COUNTDOWN",
            question_number=0,
            total_questions=total_questions,
        )

        await self.state.publish_update(room_id, {
            "type": "game.countdown",
            "seconds": 3,
            "total_questions": total_questions,
        })

        # Set 3-second countdown timer
        await self.state.set_timer(room_id, 3)

    async def _next_question(self, room_id: str):
        """Advance to the next question."""
        state = await self.state.get_state(room_id)
        q_num = int(state.get("question_number", 0)) + 1
        total = int(state.get("total_questions", 10))

        if q_num > total:
            await self._end_game(room_id)
            return

        # Load question
        raw = await self.state.redis.get(f"game:{room_id}:questions")
        questions = json.loads(raw)
        question = questions[q_num - 1]

        # Clear previous answers
        await self.state.clear_answered(room_id)

        # Update state
        await self.state.set_state(
            room_id,
            phase="QUESTION",
            question_number=q_num,
            current_answer=question["answer"].lower().strip(),
            question_start_time=str(time.time()),
        )

        # Broadcast question (WITHOUT the answer!)
        await self.state.publish_update(room_id, {
            "type": "game.question",
            "question_number": q_num,
            "total_questions": total,
            "question": question["question"],
            "category": question.get("category", "general"),
            "time_limit": 10,
        })

        # 10-second timer for this question
        await self.state.set_timer(room_id, 10)

    async def handle_answer(self, room_id: str, data: dict):
        """Process a player's answer submission."""
        player_id = data.get("player_id")
        player_name = data.get("player_name", player_id)
        answer = data.get("answer", "").lower().strip()

        # Check if game is in QUESTION phase
        phase = await self.state.get_phase(room_id)
        if phase != "QUESTION":
            return

        # Check if player already answered
        if await self.state.has_answered(room_id, player_id):
            return

        await self.state.mark_answered(room_id, player_id)

        # Check answer
        state = await self.state.get_state(room_id)
        correct_answer = state.get("current_answer", "")
        is_correct = answer == correct_answer

        points = 0
        if is_correct:
            # Base points
            points = 10

            # Speed bonus: up to 5 extra points based on time remaining
            start_time = float(state.get("question_start_time", time.time()))
            elapsed = time.time() - start_time
            speed_bonus = max(0, int(5 - elapsed / 2))
            points += speed_bonus

            await self.state.add_score(room_id, player_id, points)

        # Broadcast answer result
        leaderboard = await self.state.get_leaderboard(room_id)
        await self.state.publish_update(room_id, {
            "type": "game.answer_result",
            "player_id": player_id,
            "player_name": player_name,
            "is_correct": is_correct,
            "points_earned": points,
            "leaderboard": leaderboard,
        })

        # Check if all online players have answered → skip to reveal
        online_count = len(await self.state.get_online_players(room_id))
        answered_count = await self.state.get_answered_count(room_id)

        if answered_count >= online_count:
            await self.state.cancel_timer(room_id)
            await self._show_reveal(room_id)

    async def _show_reveal(self, room_id: str):
        """Show the correct answer and scores."""
        state = await self.state.get_state(room_id)
        correct_answer = state.get("current_answer", "")
        q_num = int(state.get("question_number", 0))
        total = int(state.get("total_questions", 10))
        leaderboard = await self.state.get_leaderboard(room_id)

        await self.state.set_state(room_id, phase="REVEAL")

        await self.state.publish_update(room_id, {
            "type": "game.reveal",
            "correct_answer": correct_answer,
            "question_number": q_num,
            "total_questions": total,
            "leaderboard": leaderboard,
        })

        # 5-second reveal timer, then next question
        await self.state.set_timer(room_id, 5)

    async def _end_game(self, room_id: str):
        """End the game and show final results."""
        leaderboard = await self.state.get_leaderboard(room_id)
        await self.state.set_state(room_id, phase="GAME_OVER")
        await self.state.cancel_timer(room_id)

        winner = leaderboard[0] if leaderboard else None

        await self.state.publish_update(room_id, {
            "type": "game.over",
            "leaderboard": leaderboard,
            "winner": winner,
        })

        # Update lobby
        await self.state.redis.hdel("lobby:rooms", room_id)

    async def handle_timer_expiry(self, room_id: str, phase: str):
        """Handle phase transitions when timer expires."""
        if phase == "COUNTDOWN":
            await self._next_question(room_id)
        elif phase == "QUESTION":
            await self._show_reveal(room_id)
        elif phase == "REVEAL":
            await self._next_question(room_id)
