"""
Connection Manager — Tracks all active WebSocket connections on THIS gateway instance.

Each gateway instance has its own ConnectionManager. Cross-server communication
happens through Redis Pub/Sub, not through this class.
"""

import asyncio
import json
import logging
from typing import Dict

from fastapi import WebSocket

logger = logging.getLogger(__name__)


class ConnectionManager:
    def __init__(self):
        # room_id -> {player_id: WebSocket}
        self.rooms: Dict[str, Dict[str, WebSocket]] = {}

    @property
    def total_connections(self) -> int:
        return sum(len(players) for players in self.rooms.values())

    async def connect(self, room_id: str, player_id: str, websocket: WebSocket):
        if room_id not in self.rooms:
            self.rooms[room_id] = {}
        self.rooms[room_id][player_id] = websocket

    def disconnect(self, room_id: str, player_id: str):
        if room_id in self.rooms:
            self.rooms[room_id].pop(player_id, None)
            if not self.rooms[room_id]:
                del self.rooms[room_id]

    async def send_to_player(self, room_id: str, player_id: str, message: dict):
        ws = self.rooms.get(room_id, {}).get(player_id)
        if ws:
            try:
                await ws.send_json(message)
            except Exception:
                self.disconnect(room_id, player_id)

    async def broadcast(self, room_id: str, message: dict, exclude: str = None):
        """Send a message to all players in a room on THIS server."""
        if room_id not in self.rooms:
            return

        disconnected = []
        for player_id, ws in self.rooms[room_id].items():
            if player_id == exclude:
                continue
            try:
                await ws.send_json(message)
            except Exception:
                disconnected.append(player_id)

        for pid in disconnected:
            self.disconnect(room_id, pid)
