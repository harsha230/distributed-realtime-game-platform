"""
Load testing script — Simulates N concurrent players across M rooms.

Usage:
  python scripts/simulate_players.py --players 100 --rooms 10
  python scripts/simulate_players.py --players 10000 --rooms 500 --ramp-rate 200
  python scripts/simulate_players.py --players 100000 --rooms 5000 --ramp-rate 500

Each simulated player:
  1. Connects via WebSocket
  2. Joins a room (auto-created via REST API)
  3. One player per room starts the game
  4. Submits random answers at random intervals
  5. Reports latency metrics

Ramp-up: Players connect in batches (--ramp-rate per second) to avoid
overwhelming the server with a thundering herd.
"""

import argparse
import asyncio
import json
import random
import statistics
import sys
import time
from collections import defaultdict
from dataclasses import dataclass, field

try:
    import websockets
except ImportError:
    print("Install websockets: pip install websockets")
    sys.exit(1)

try:
    import aiohttp
except ImportError:
    aiohttp = None

API_BASE = "http://localhost:8000"


@dataclass
class Metrics:
    connected: int = 0
    connection_failed: int = 0
    answers_sent: int = 0
    messages_received: int = 0
    games_completed: int = 0
    errors: int = 0
    connect_times: list = field(default_factory=list)
    message_latencies: list = field(default_factory=list)
    first_connect_at: float = 0
    last_connect_at: float = 0
    peak_concurrent: int = 0
    _current_concurrent: int = 0
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    async def record_connect(self, connect_time_ms: float):
        async with self._lock:
            self.connected += 1
            self._current_concurrent += 1
            self.peak_concurrent = max(self.peak_concurrent, self._current_concurrent)
            self.connect_times.append(connect_time_ms)
            now = time.time()
            if self.first_connect_at == 0:
                self.first_connect_at = now
            self.last_connect_at = now

    async def record_disconnect(self):
        async with self._lock:
            self._current_concurrent -= 1

    async def record_latency(self, latency_ms: float):
        async with self._lock:
            self.message_latencies.append(latency_ms)

    def percentile(self, data, pct):
        if not data:
            return 0
        sorted_data = sorted(data)
        idx = int(len(sorted_data) * pct / 100)
        return sorted_data[min(idx, len(sorted_data) - 1)]


def print_progress(metrics: Metrics, total: int, start_time: float):
    elapsed = time.time() - start_time
    rate = metrics.connected / elapsed if elapsed > 0 else 0
    sys.stdout.write(
        f"\r  Connected: {metrics.connected}/{total} "
        f"({rate:.0f}/s) | "
        f"Errors: {metrics.errors} | "
        f"Peak concurrent: {metrics.peak_concurrent} | "
        f"Elapsed: {elapsed:.1f}s"
    )
    sys.stdout.flush()


async def create_room(session, room_id: str, game_type: str, host: str):
    """Create a room via REST API."""
    try:
        if aiohttp and isinstance(session, aiohttp.ClientSession):
            async with session.post(
                f"{API_BASE}/rooms",
                json={"room_id": room_id, "game_type": game_type, "host": host},
            ) as resp:
                return resp.status == 201
        else:
            # Fallback: use websockets or skip
            import urllib.request
            req = urllib.request.Request(
                f"{API_BASE}/rooms",
                data=json.dumps({"room_id": room_id, "game_type": game_type, "host": host}).encode(),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            urllib.request.urlopen(req)
            return True
    except Exception as e:
        return False


async def simulate_player(
    room_id: str,
    player_name: str,
    player_idx: int,
    ws_url: str,
    metrics: Metrics,
    is_host: bool = False,
    game_duration: float = 60,
):
    """Simulate a single player connection."""
    uri = f"{ws_url}/{room_id}?name={player_name}&player_id={player_name}"
    connect_start = time.time()
    deadline = connect_start + game_duration

    try:
        async with websockets.connect(
            uri,
            ping_interval=20,
            ping_timeout=10,
            close_timeout=5,
            max_size=2**20,  # 1MB max message
        ) as ws:
            connect_time = (time.time() - connect_start) * 1000
            await metrics.record_connect(connect_time)

            # If host, start the game after a small delay
            if is_host:
                await asyncio.sleep(2.0)
                await ws.send(json.dumps({"type": "game.start", "total_questions": 5}))

            try:
                while time.time() < deadline:
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=5.0)
                    except asyncio.TimeoutError:
                        continue
                    except websockets.ConnectionClosed:
                        break

                    recv_time = time.time()
                    metrics.messages_received += 1
                    data = json.loads(raw)
                    msg_type = data.get("type", "")

                    if msg_type == "game.question":
                        await asyncio.sleep(random.uniform(0.3, 2.0))
                        answers = ["1989", "mercury", "stack", "tokyo", "404",
                                   "quicksort", "python", "linux", "42", "http"]
                        send_start = time.time()
                        await ws.send(json.dumps({
                            "type": "game.answer",
                            "answer": random.choice(answers),
                        }))
                        latency = (time.time() - send_start) * 1000
                        await metrics.record_latency(latency)
                        metrics.answers_sent += 1

                    elif msg_type == "game.turn":
                        # Word chain: submit a word if it's our turn
                        if data.get("player_id") == player_name:
                            await asyncio.sleep(random.uniform(0.5, 2.0))
                            letter = (data.get("last_letter") or "a").lower()
                            words = {
                                "a": "apple", "b": "banana", "c": "cat", "d": "dog",
                                "e": "elephant", "f": "fox", "g": "grape", "h": "house",
                                "i": "ice", "j": "jungle", "k": "kite", "l": "lion",
                                "m": "moon", "n": "night", "o": "orange", "p": "planet",
                                "q": "queen", "r": "river", "s": "sun", "t": "tree",
                                "u": "umbrella", "v": "violet", "w": "water", "x": "xenon",
                                "y": "yellow", "z": "zebra",
                            }
                            word = words.get(letter, f"{letter}word")
                            await ws.send(json.dumps({
                                "type": "game.word",
                                "word": word,
                            }))
                            metrics.answers_sent += 1

                    elif msg_type == "game.over":
                        metrics.games_completed += 1
                        break

            except websockets.ConnectionClosed:
                pass

            await metrics.record_disconnect()

    except (ConnectionRefusedError, OSError) as e:
        metrics.connection_failed += 1
        metrics.errors += 1
    except Exception as e:
        metrics.errors += 1
        await metrics.record_disconnect()


async def run_load_test(args):
    metrics = Metrics()
    game_types = ["trivia", "word_chain"]

    print(f"{'='*60}")
    print(f"  LOAD TEST: {args.players:,} players across {args.rooms} rooms")
    print(f"  Ramp rate: {args.ramp_rate} connections/sec")
    print(f"  Game duration: {args.duration}s per game")
    print(f"  WebSocket URL: {args.ws_url}")
    print(f"{'='*60}")
    print()

    # Step 1: Create rooms via REST API
    print(f"[1/3] Creating {args.rooms} rooms...")
    room_ids = []

    if aiohttp:
        async with aiohttp.ClientSession() as session:
            for i in range(args.rooms):
                room_id = f"load-{i:05d}"
                game_type = random.choice(game_types)
                host = f"bot-{i}-0"
                await create_room(session, room_id, game_type, host)
                room_ids.append(room_id)
                if (i + 1) % 100 == 0:
                    sys.stdout.write(f"\r  Created {i+1}/{args.rooms} rooms")
                    sys.stdout.flush()
    else:
        for i in range(args.rooms):
            room_id = f"load-{i:05d}"
            game_type = random.choice(game_types)
            host = f"bot-{i}-0"
            await create_room(None, room_id, game_type, host)
            room_ids.append(room_id)
            if (i + 1) % 100 == 0:
                sys.stdout.write(f"\r  Created {i+1}/{args.rooms} rooms")
                sys.stdout.flush()

    print(f"\r  Created {len(room_ids)} rooms            ")

    # Step 2: Connect players in batches
    print(f"\n[2/3] Ramping up {args.players:,} players ({args.ramp_rate}/sec)...")

    players_per_room = args.players // args.rooms
    tasks = []
    start_time = time.time()

    # Build task list
    task_defs = []
    for room_idx, room_id in enumerate(room_ids):
        for p in range(players_per_room):
            name = f"bot-{room_idx}-{p}"
            is_host = (p == 0)
            task_defs.append((room_id, name, p, is_host))

    # Add remaining players to last rooms
    remainder = args.players - (players_per_room * args.rooms)
    for r in range(remainder):
        room_id = room_ids[r % len(room_ids)]
        name = f"bot-extra-{r}"
        task_defs.append((room_id, name, players_per_room + r, False))

    # Launch in batches
    batch_size = args.ramp_rate
    all_tasks = []

    for batch_start in range(0, len(task_defs), batch_size):
        batch = task_defs[batch_start:batch_start + batch_size]
        batch_tasks = []
        for room_id, name, idx, is_host in batch:
            t = asyncio.create_task(
                simulate_player(
                    room_id, name, idx, args.ws_url, metrics,
                    is_host=is_host, game_duration=args.duration,
                )
            )
            batch_tasks.append(t)
            all_tasks.append(t)

        # Print progress
        print_progress(metrics, args.players, start_time)

        # Wait before next batch (1 second per batch for ramp rate control)
        if batch_start + batch_size < len(task_defs):
            await asyncio.sleep(1.0)

    # Step 3: Wait for all players to finish
    print(f"\n\n[3/3] Waiting for games to complete (max {args.duration}s)...")

    # Progress updates while waiting
    progress_task = asyncio.create_task(_progress_loop(metrics, args.players, start_time))

    await asyncio.gather(*all_tasks, return_exceptions=True)
    progress_task.cancel()

    elapsed = time.time() - start_time
    print_results(metrics, elapsed, args)


async def _progress_loop(metrics, total, start_time):
    try:
        while True:
            await asyncio.sleep(2)
            print_progress(metrics, total, start_time)
    except asyncio.CancelledError:
        pass


def print_results(metrics: Metrics, elapsed: float, args):
    print(f"\n\n{'='*60}")
    print(f"  LOAD TEST RESULTS")
    print(f"{'='*60}")
    print()
    print(f"  Configuration:")
    print(f"    Target players:     {args.players:,}")
    print(f"    Rooms:              {args.rooms}")
    print(f"    Players/room:       {args.players // args.rooms}")
    print(f"    Ramp rate:          {args.ramp_rate}/sec")
    print()
    print(f"  Connections:")
    print(f"    Successful:         {metrics.connected:,}")
    print(f"    Failed:             {metrics.connection_failed:,}")
    print(f"    Peak concurrent:    {metrics.peak_concurrent:,}")
    connect_rate = metrics.connected / elapsed if elapsed > 0 else 0
    print(f"    Connect rate:       {connect_rate:.0f} conn/s")
    print()
    print(f"  Activity:")
    print(f"    Messages received:  {metrics.messages_received:,}")
    print(f"    Answers sent:       {metrics.answers_sent:,}")
    print(f"    Games completed:    {metrics.games_completed:,}")
    print(f"    Errors:             {metrics.errors:,}")
    msg_rate = metrics.messages_received / elapsed if elapsed > 0 else 0
    print(f"    Message throughput: {msg_rate:,.0f} msg/s")
    print()

    if metrics.connect_times:
        ct = metrics.connect_times
        print(f"  Connect Latency (ms):")
        print(f"    Min:    {min(ct):.1f}")
        print(f"    Avg:    {statistics.mean(ct):.1f}")
        print(f"    p50:    {metrics.percentile(ct, 50):.1f}")
        print(f"    p95:    {metrics.percentile(ct, 95):.1f}")
        print(f"    p99:    {metrics.percentile(ct, 99):.1f}")
        print(f"    Max:    {max(ct):.1f}")
        print()

    if metrics.message_latencies:
        ml = metrics.message_latencies
        print(f"  Message Send Latency (ms):")
        print(f"    Min:    {min(ml):.2f}")
        print(f"    Avg:    {statistics.mean(ml):.2f}")
        print(f"    p50:    {metrics.percentile(ml, 50):.2f}")
        print(f"    p95:    {metrics.percentile(ml, 95):.2f}")
        print(f"    p99:    {metrics.percentile(ml, 99):.2f}")
        print(f"    Max:    {max(ml):.2f}")
        print()

    print(f"  Duration: {elapsed:.1f}s")
    success_rate = (metrics.connected / args.players * 100) if args.players > 0 else 0
    print(f"  Success rate: {success_rate:.1f}%")
    print(f"{'='*60}")


def main():
    parser = argparse.ArgumentParser(description="Load test multiplayer chat games")
    parser.add_argument("--players", type=int, default=100, help="Total simulated players")
    parser.add_argument("--rooms", type=int, default=10, help="Number of game rooms")
    parser.add_argument("--ramp-rate", type=int, default=100, help="Connections per second during ramp-up")
    parser.add_argument("--duration", type=int, default=60, help="Max game duration in seconds")
    parser.add_argument("--ws-url", default="ws://localhost:8000/ws", help="WebSocket base URL")
    args = parser.parse_args()

    # Increase file descriptor limit for high connection counts
    try:
        import resource
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        target = min(max(args.players * 2, 10240), hard)
        resource.setrlimit(resource.RLIMIT_NOFILE, (target, hard))
        print(f"File descriptor limit: {target}")
    except Exception:
        pass

    asyncio.run(run_load_test(args))


if __name__ == "__main__":
    main()
