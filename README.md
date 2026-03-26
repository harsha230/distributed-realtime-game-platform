# Distributed Realtime Game Platform

A resume-ready distributed systems project that demonstrates how to build low-latency multiplayer experiences with event-driven backend services. The platform supports live room creation, real-time gameplay, chat, leaderboards, analytics, and fault-tolerant session recovery using Kafka, Redis, FastAPI, React, and Docker Compose.

## Resume Summary

Built a multiplayer gaming platform with horizontally scalable WebSocket gateways, Kafka-based event streaming, Redis-backed game state, PostgreSQL persistence, and a React client. The system supports multiple game modes, live room coordination, real-time score updates, and resilient reconnection when service instances fail.

## Key Highlights

- Designed a **7-service distributed architecture** using Docker Compose
- Implemented **real-time multiplayer gameplay** over WebSockets
- Used **Kafka topics as the event backbone** for ordered room-level processing
- Stored active game state in **Redis** for fast reads, timers, and pub/sub fan-out
- Persisted chat history and results to **PostgreSQL**
- Added **load-testing scripts** for simulating concurrent players
- Built support for **Trivia, Word Chain, and Mafia/Werewolf**

## Architecture

```text
Browser ──WebSocket──▶ Gateway ──Kafka──▶ Game Engine ──Redis──▶ Gateway ──WebSocket──▶ Browser
                        │                      │                    ▲
                        │                      ▼                    │
                        │                   Redis ──Pub/Sub─────────┘
                        │
                        ▼
                 Chat Consumer ──▶ PostgreSQL
```

## Services

| Service | Responsibility |
|---------|----------------|
| WebSocket Gateway | Handles player connections and forwards room events |
| Game Engine | Processes game logic, phases, scoring, and room state |
| Chat Consumer | Stores chat messages and completed game data |
| Analytics | Aggregates player and platform metrics |
| Kafka | Durable event broker for ordered room activity |
| Redis | In-memory state store, timers, and pub/sub distribution |
| PostgreSQL | Persistent storage for chat history and game outcomes |

## Supported Game Modes

- **Live Trivia**: timed questions, speed-based scoring, live leaderboard updates
- **Word Chain**: turn-based validation with ordered event handling
- **Mafia / Werewolf**: role-based multiplayer state transitions and voting rounds

## Tech Stack

- **Backend:** FastAPI, Python, WebSockets
- **Messaging:** Apache Kafka
- **State & caching:** Redis
- **Database:** PostgreSQL
- **Frontend:** React
- **Infrastructure:** Docker Compose

## Local Setup

```bash
docker-compose up --build --scale websocket-gateway=2 --scale game-engine=2
```

Open [http://localhost:3000](http://localhost:3000) after the containers start.

Optional seed step for trivia questions:

```bash
pip install redis
python scripts/seed_questions.py
```

## Testing

```bash
# unit tests
cd tests
pytest -v

# load test
pip install websockets
python scripts/simulate_players.py --players 100 --rooms 5
```

## Fault Tolerance

- Gateway instances are stateless, so players can reconnect to a different instance after a failure
- Redis preserves active room state for low-latency recovery
- Kafka allows consumers to resume processing from committed offsets
- Dead-letter handling supports debugging failed events

## Resume Project Title Suggestion

Use this project as:

**Distributed Realtime Game Platform**

Alternative titles:

- **Realtime Multiplayer Systems Platform**
- **Event-Driven Multiplayer Gaming Platform**
- **Scalable Realtime Game Infrastructure**
