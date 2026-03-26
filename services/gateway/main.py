"""
WebSocket Gateway — Stateless entry point for all player connections.

This service does NOT process game logic. It:
1. Accepts WebSocket connections from browsers
2. Forwards player actions to Kafka (producer)
3. Subscribes to Redis Pub/Sub for state updates
4. Pushes updates back to connected browsers

Scaling: Run N instances behind a load balancer. Each is independent.
"""

import asyncio
import json
import logging
import os
import time
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from kafka_producer import KafkaEventProducer
from redis_subscriber import RedisSubscriber
from connection_manager import ConnectionManager

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

SERVER_ID = os.getenv("SERVER_ID", f"gateway-{uuid.uuid4().hex[:8]}")
KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")

producer: KafkaEventProducer = None
subscriber: RedisSubscriber = None
manager = ConnectionManager()


@asynccontextmanager
async def lifespan(app: FastAPI):
    global producer, subscriber
    logger.info(f"Starting WebSocket Gateway [{SERVER_ID}]")

    producer = KafkaEventProducer(KAFKA_SERVERS)
    await producer.start()

    subscriber = RedisSubscriber(REDIS_URL, manager)
    await subscriber.start()

    logger.info(f"Gateway [{SERVER_ID}] ready — Kafka + Redis connected")
    yield

    await producer.stop()
    await subscriber.stop()
    logger.info(f"Gateway [{SERVER_ID}] shut down")


app = FastAPI(title="Game Gateway", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ── REST Endpoints ──────────────────────────────────────────────────────────

@app.get("/health")
async def health():
    return {
        "status": "healthy",
        "server_id": SERVER_ID,
        "connections": manager.total_connections,
        "rooms": list(manager.rooms.keys()),
    }


@app.post("/rooms")
async def create_room(payload: dict):
    """Create a new game room. Stores metadata in Redis."""
    room_id = payload.get("room_id") or f"room-{uuid.uuid4().hex[:8]}"
    game_type = payload.get("game_type", "trivia")
    host = payload.get("host", "anonymous")
    max_players = payload.get("max_players", 20)

    room_data = {
        "room_id": room_id,
        "game_type": game_type,
        "host": host,
        "max_players": str(max_players),
        "status": "waiting",
        "created_at": str(time.time()),
        "player_count": "0",
    }

    redis = subscriber.redis
    await redis.hset(f"lobby:rooms", room_id, json.dumps(room_data))
    await redis.hset(f"game:{room_id}:state", mapping={
        "phase": "LOBBY",
        "game_type": game_type,
        "host": host,
        "max_players": str(max_players),
        "question_number": "0",
        "total_questions": "10",
    })

    # Publish room creation event to Kafka
    await producer.send_event(
        topic=f"game.{room_id}.events",
        event_type="room.created",
        room_id=room_id,
        data=room_data,
    )

    logger.info(f"Room created: {room_id} ({game_type}) by {host}")
    return JSONResponse(room_data, status_code=201)


@app.get("/rooms")
async def list_rooms():
    """List all active rooms from Redis."""
    redis = subscriber.redis
    raw = await redis.hgetall("lobby:rooms")
    rooms = []
    for room_id, data in raw.items():
        room = json.loads(data)
        # Get live player count
        players = await redis.hgetall(f"game:{room_id}:players")
        room["player_count"] = str(len(players))
        rooms.append(room)
    return rooms


@app.get("/rooms/{room_id}")
async def get_room(room_id: str):
    redis = subscriber.redis
    state = await redis.hgetall(f"game:{room_id}:state")
    if not state:
        raise HTTPException(404, "Room not found")
    players = await redis.hgetall(f"game:{room_id}:players")
    scores = await redis.zrevrange(f"game:{room_id}:scores", 0, -1, withscores=True)
    return {
        "state": state,
        "players": {k: json.loads(v) for k, v in players.items()},
        "leaderboard": [{"player": p, "score": int(s)} for p, s in scores],
    }


# ── WebSocket Endpoint ──────────────────────────────────────────────────────

@app.websocket("/ws/{room_id}")
async def websocket_endpoint(websocket: WebSocket, room_id: str):
    await websocket.accept()

    # Assign a player ID
    player_id = websocket.query_params.get("player_id") or f"player-{uuid.uuid4().hex[:6]}"
    player_name = websocket.query_params.get("name") or player_id

    # Register connection
    await manager.connect(room_id, player_id, websocket)
    await subscriber.subscribe_room(room_id)

    # Register player presence in Redis
    redis = subscriber.redis
    player_data = json.dumps({
        "name": player_name,
        "server": SERVER_ID,
        "status": "online",
        "connected_at": time.time(),
    })
    await redis.hset(f"game:{room_id}:players", player_id, player_data)

    # Publish join event
    await producer.send_event(
        topic=f"game.{room_id}.events",
        event_type="player.joined",
        room_id=room_id,
        data={"player_id": player_id, "name": player_name, "server": SERVER_ID},
    )

    # Send current state to the joining player
    state = await redis.hgetall(f"game:{room_id}:state")
    scores = await redis.zrevrange(f"game:{room_id}:scores", 0, -1, withscores=True)
    players = await redis.hgetall(f"game:{room_id}:players")
    await websocket.send_json({
        "type": "state.sync",
        "state": state,
        "leaderboard": [{"player": p, "score": int(s)} for p, s in scores],
        "players": {k: json.loads(v) for k, v in players.items()},
        "your_id": player_id,
    })

    logger.info(f"[{SERVER_ID}] Player {player_name} ({player_id}) joined {room_id}")

    try:
        while True:
            raw = await websocket.receive_text()
            data = json.loads(raw)
            event_type = data.get("type", "unknown")

            # Forward ALL player actions to Kafka — gateway is stateless
            topic = f"game.{room_id}.chat" if event_type == "chat.message" else f"game.{room_id}.events"
            await producer.send_event(
                topic=topic,
                event_type=event_type,
                room_id=room_id,
                data={
                    **data,
                    "player_id": player_id,
                    "player_name": player_name,
                    "server_id": SERVER_ID,
                },
            )

    except WebSocketDisconnect:
        logger.info(f"[{SERVER_ID}] Player {player_name} disconnected from {room_id}")
    except Exception as e:
        logger.error(f"[{SERVER_ID}] WebSocket error for {player_name}: {e}")
    finally:
        manager.disconnect(room_id, player_id)

        # Update presence
        await redis.hset(f"game:{room_id}:players", player_id, json.dumps({
            "name": player_name,
            "server": SERVER_ID,
            "status": "disconnected",
            "disconnected_at": time.time(),
        }))

        await producer.send_event(
            topic=f"game.{room_id}.events",
            event_type="player.disconnected",
            room_id=room_id,
            data={"player_id": player_id, "name": player_name},
        )

