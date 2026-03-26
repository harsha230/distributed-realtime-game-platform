"""
Chat Consumer — Persists chat messages and game results to PostgreSQL.

Consumes from:
  - game.*.chat — Chat messages for persistence and search
  - game.results — Completed game outcomes for ELO calculation

This consumer can lag behind without affecting gameplay — it's
independent from the real-time game flow (Kafka consumer group isolation).
"""

import asyncio
import json
import logging
import os
import re
import signal

import asyncpg
from aiokafka import AIOKafkaConsumer

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://gameuser:gamepass@localhost:5432/chatgames")


class ChatConsumer:
    def __init__(self):
        self.consumer: AIOKafkaConsumer = None
        self.db: asyncpg.Pool = None
        self._running = True

    async def start(self):
        logger.info("Starting Chat Consumer")

        self.db = await asyncpg.create_pool(DATABASE_URL, min_size=2, max_size=10)

        self.consumer = AIOKafkaConsumer(
            bootstrap_servers=KAFKA_SERVERS,
            group_id="chat-consumer",
            auto_offset_reset="earliest",
            enable_auto_commit=True,
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        )

        self.consumer.subscribe(pattern=re.compile(r"game\..*\.(chat|results)"))
        await self.consumer.start()
        logger.info("Chat Consumer ready")

        try:
            async for msg in self.consumer:
                if not self._running:
                    break
                try:
                    await self._process(msg.topic, msg.value)
                except Exception as e:
                    logger.error(f"Error processing message: {e}", exc_info=True)
        finally:
            await self.consumer.stop()
            await self.db.close()

    async def _process(self, topic: str, event: dict):
        if ".chat" in topic:
            await self._store_chat(event)
        elif ".results" in topic or event.get("type") == "game.over":
            await self._store_game_result(event)

    async def _store_chat(self, event: dict):
        data = event.get("data", {})
        await self.db.execute(
            """INSERT INTO chat_messages (room_id, player_id, player_name, message, message_type)
               VALUES ($1, $2, $3, $4, $5)""",
            event.get("room_id", ""),
            data.get("player_id", ""),
            data.get("player_name", "anonymous"),
            data.get("message", ""),
            data.get("message_type", "chat"),
        )

    async def _store_game_result(self, event: dict):
        data = event.get("data", {})
        room_id = event.get("room_id", "")
        game_id = event.get("event_id", room_id)

        # Upsert game record
        await self.db.execute(
            """INSERT INTO games (id, room_id, game_type, status, player_count, completed_at)
               VALUES ($1, $2, $3, 'completed', $4, NOW())
               ON CONFLICT (id) DO NOTHING""",
            game_id,
            room_id,
            data.get("game_type", "trivia"),
            data.get("player_count", 0),
        )

        # Store player results and update ELO
        leaderboard = data.get("leaderboard", [])
        for entry in leaderboard:
            player_id = entry.get("player", "")
            score = entry.get("score", 0)
            rank = entry.get("rank", 0)

            # Upsert player
            await self.db.execute(
                """INSERT INTO players (id, name, games_played, total_score)
                   VALUES ($1, $1, 1, $2)
                   ON CONFLICT (id) DO UPDATE
                   SET games_played = players.games_played + 1,
                       total_score = players.total_score + $2,
                       last_seen = NOW()""",
                player_id, score,
            )

            # Store game participation
            await self.db.execute(
                """INSERT INTO game_players (game_id, player_id, final_score, final_rank)
                   VALUES ($1, $2, $3, $4)
                   ON CONFLICT DO NOTHING""",
                game_id, player_id, score, rank,
            )

        # Update winner
        winner = data.get("winner")
        if winner:
            winner_id = winner.get("player", "") if isinstance(winner, dict) else str(winner)
            await self.db.execute(
                """UPDATE games SET winner_id = $1 WHERE id = $2""",
                winner_id, game_id,
            )
            await self.db.execute(
                """UPDATE players SET games_won = games_won + 1 WHERE id = $1""",
                winner_id,
            )

    def shutdown(self):
        self._running = False


async def main():
    consumer = ChatConsumer()
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, consumer.shutdown)
    await consumer.start()


if __name__ == "__main__":
    asyncio.run(main())
