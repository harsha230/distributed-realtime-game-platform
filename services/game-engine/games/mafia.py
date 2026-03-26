"""
Mafia/Werewolf — Social deduction with secret roles, day/night phases, voting.

Roles:
  - Villager: No special power. Votes during the day.
  - Mafia: Knows other mafia. Votes to eliminate during the night.
  - Doctor: Can protect one player each night.
  - Detective: Can investigate one player each night to learn their role.

State Machine:
  LOBBY → ROLE_REVEAL (10s) → NIGHT (30s) → DAY_DISCUSSION (60s)
       → DAY_VOTE (20s) → NIGHT → ... → GAME_OVER

Win conditions:
  - Villagers win: All mafia eliminated
  - Mafia wins: Mafia count >= villager count

Distributed challenge: Secret state. Each player has hidden information.
The game engine must selectively publish — mafia get a private channel,
dead players are excluded. Phase transitions must be atomic.
"""

import json
import logging
import random

from redis_state import RedisStateManager

logger = logging.getLogger(__name__)

ROLE_DISTRIBUTION = {
    4: {"mafia": 1, "doctor": 1, "detective": 0, "villager": 2},
    5: {"mafia": 1, "doctor": 1, "detective": 1, "villager": 2},
    6: {"mafia": 2, "doctor": 1, "detective": 1, "villager": 2},
    7: {"mafia": 2, "doctor": 1, "detective": 1, "villager": 3},
    8: {"mafia": 2, "doctor": 1, "detective": 1, "villager": 4},
    9: {"mafia": 3, "doctor": 1, "detective": 1, "villager": 4},
    10: {"mafia": 3, "doctor": 1, "detective": 1, "villager": 5},
}


class MafiaGame:
    def __init__(self, state: RedisStateManager):
        self.state = state

    async def start(self, room_id: str, data: dict):
        players = await self.state.get_online_players(room_id)
        player_ids = list(players.keys())
        count = len(player_ids)

        if count < 4:
            await self.state.publish_update(room_id, {
                "type": "game.error",
                "message": "Need at least 4 players for Mafia",
            })
            return

        # Assign roles
        dist = ROLE_DISTRIBUTION.get(min(count, 10), ROLE_DISTRIBUTION[10])
        roles_pool = []
        for role, num in dist.items():
            roles_pool.extend([role] * num)
        # Pad with villagers if needed
        while len(roles_pool) < count:
            roles_pool.append("villager")
        random.shuffle(roles_pool)

        role_assignments = {}
        mafia_members = []
        for i, pid in enumerate(player_ids):
            role = roles_pool[i]
            role_assignments[pid] = role
            if role == "mafia":
                mafia_members.append(pid)

        # Store roles secretly in Redis
        await self.state.redis.set(
            f"game:{room_id}:roles",
            json.dumps(role_assignments),
        )
        await self.state.redis.set(
            f"game:{room_id}:alive",
            json.dumps(player_ids),
        )
        await self.state.redis.set(
            f"game:{room_id}:mafia",
            json.dumps(mafia_members),
        )

        await self.state.set_state(
            room_id,
            phase="ROLE_REVEAL",
            game_type="mafia",
            round_number=0,
            night_target="",
            doctor_protect="",
            detective_target="",
        )

        # Send each player their role privately via targeted update
        for pid, role in role_assignments.items():
            name = players.get(pid, {}).get("name", pid)
            role_info = {
                "type": "game.role_assigned",
                "target_player": pid,
                "role": role,
                "description": self._role_description(role),
            }
            # If mafia, also tell them who the other mafia members are
            if role == "mafia":
                role_info["mafia_members"] = [
                    {"id": m, "name": players.get(m, {}).get("name", m)}
                    for m in mafia_members
                ]
            await self.state.publish_update(room_id, role_info)

        # Public announcement (no roles revealed)
        await self.state.publish_update(room_id, {
            "type": "game.started",
            "message": "Roles have been assigned! The night is coming...",
            "player_count": count,
            "game_type": "mafia",
        })

        await self.state.set_timer(room_id, 10)

    def _role_description(self, role: str) -> str:
        descriptions = {
            "villager": "You are a Villager. Find and vote out the Mafia during the day.",
            "mafia": "You are Mafia. Eliminate villagers at night. Don't get caught.",
            "doctor": "You are the Doctor. Each night, choose one player to protect.",
            "detective": "You are the Detective. Each night, investigate one player's role.",
        }
        return descriptions.get(role, "Unknown role")

    async def _start_night(self, room_id: str):
        state = await self.state.get_state(room_id)
        round_num = int(state.get("round_number", 0)) + 1

        # Clear night actions
        await self.state.redis.delete(f"game:{room_id}:night_votes")
        await self.state.set_state(
            room_id,
            phase="NIGHT",
            round_number=round_num,
            night_target="",
            doctor_protect="",
            detective_target="",
        )

        raw_alive = await self.state.redis.get(f"game:{room_id}:alive")
        alive = json.loads(raw_alive)
        players = await self.state.get_players(room_id)

        await self.state.publish_update(room_id, {
            "type": "game.night",
            "round": round_num,
            "message": "Night falls. Mafia, choose your target. Doctor, protect someone. Detective, investigate.",
            "time_limit": 30,
            "candidates": [{"id": p, "name": players.get(p, {}).get("name", p)} for p in alive],
        })

        await self.state.set_timer(room_id, 30)

    async def handle_vote(self, room_id: str, data: dict):
        state = await self.state.get_state(room_id)
        phase = state.get("phase")
        player_id = data.get("player_id")
        target = data.get("target")
        vote_type = data.get("vote_type", "day")

        raw_roles = await self.state.redis.get(f"game:{room_id}:roles")
        roles = json.loads(raw_roles) if raw_roles else {}
        role = roles.get(player_id, "villager")

        if phase == "NIGHT":
            if role == "mafia" and vote_type == "night_kill":
                await self.state.redis.hset(f"game:{room_id}:night_votes", player_id, target)
                await self._check_night_complete(room_id)
            elif role == "doctor" and vote_type == "doctor_protect":
                await self.state.set_state(room_id, doctor_protect=target)
                await self._check_night_complete(room_id)
            elif role == "detective" and vote_type == "detective_investigate":
                target_role = roles.get(target, "villager")
                await self.state.publish_update(room_id, {
                    "type": "game.investigation_result",
                    "target_player": player_id,
                    "investigated": target,
                    "is_mafia": target_role == "mafia",
                })
                await self.state.set_state(room_id, detective_target=target)
                await self._check_night_complete(room_id)

        elif phase == "DAY_VOTE":
            await self.state.redis.hset(f"game:{room_id}:day_votes", player_id, target)
            raw_alive = await self.state.redis.get(f"game:{room_id}:alive")
            alive = json.loads(raw_alive)
            vote_count = await self.state.redis.hlen(f"game:{room_id}:day_votes")

            if vote_count >= len(alive):
                await self.state.cancel_timer(room_id)
                await self._resolve_day_vote(room_id)

    async def _check_night_complete(self, room_id: str):
        raw_mafia = await self.state.redis.get(f"game:{room_id}:mafia")
        mafia = json.loads(raw_mafia)
        raw_alive = await self.state.redis.get(f"game:{room_id}:alive")
        alive = json.loads(raw_alive)
        raw_roles = await self.state.redis.get(f"game:{room_id}:roles")
        roles = json.loads(raw_roles)

        alive_mafia = [m for m in mafia if m in alive]
        mafia_votes = await self.state.redis.hlen(f"game:{room_id}:night_votes")

        state = await self.state.get_state(room_id)
        doctor_done = state.get("doctor_protect") != "" or "doctor" not in [roles.get(p) for p in alive]
        detective_done = state.get("detective_target") != "" or "detective" not in [roles.get(p) for p in alive]

        if mafia_votes >= len(alive_mafia) and doctor_done and detective_done:
            await self.state.cancel_timer(room_id)
            await self._resolve_night(room_id)

    async def _resolve_night(self, room_id: str):
        state = await self.state.get_state(room_id)
        night_votes = await self.state.redis.hgetall(f"game:{room_id}:night_votes")
        doctor_protect = state.get("doctor_protect", "")

        # Tally mafia votes
        target_counts = {}
        for voter, target in night_votes.items():
            target_counts[target] = target_counts.get(target, 0) + 1

        killed = max(target_counts, key=target_counts.get) if target_counts else None

        # Doctor protection
        if killed == doctor_protect:
            killed = None
            await self.state.publish_update(room_id, {
                "type": "game.night_result",
                "message": "The sun rises. No one was killed last night! The Doctor saved someone.",
                "killed": None,
            })
        elif killed:
            raw_alive = await self.state.redis.get(f"game:{room_id}:alive")
            alive = json.loads(raw_alive)
            alive.remove(killed)
            await self.state.redis.set(f"game:{room_id}:alive", json.dumps(alive))

            players = await self.state.get_players(room_id)
            killed_name = players.get(killed, {}).get("name", killed)

            await self.state.publish_update(room_id, {
                "type": "game.night_result",
                "message": f"The sun rises. {killed_name} was found dead.",
                "killed": killed,
                "killed_name": killed_name,
            })

        # Check win condition
        if await self._check_win(room_id):
            return

        # Start day discussion
        await self._start_day(room_id)

    async def _start_day(self, room_id: str):
        await self.state.redis.delete(f"game:{room_id}:day_votes")
        await self.state.set_state(room_id, phase="DAY_DISCUSSION")

        await self.state.publish_update(room_id, {
            "type": "game.day_discussion",
            "message": "Discuss who you think the Mafia is. Voting begins in 60 seconds.",
            "time_limit": 60,
        })

        await self.state.set_timer(room_id, 60)

    async def _start_voting(self, room_id: str):
        await self.state.set_state(room_id, phase="DAY_VOTE")

        raw_alive = await self.state.redis.get(f"game:{room_id}:alive")
        alive = json.loads(raw_alive)
        players = await self.state.get_players(room_id)

        await self.state.publish_update(room_id, {
            "type": "game.day_vote",
            "message": "Vote to eliminate a player!",
            "candidates": [{"id": p, "name": players.get(p, {}).get("name", p)} for p in alive],
            "time_limit": 20,
        })

        await self.state.set_timer(room_id, 20)

    async def _resolve_day_vote(self, room_id: str):
        votes = await self.state.redis.hgetall(f"game:{room_id}:day_votes")
        target_counts = {}
        for voter, target in votes.items():
            target_counts[target] = target_counts.get(target, 0) + 1

        if not target_counts:
            await self.state.publish_update(room_id, {
                "type": "game.vote_result",
                "message": "No votes were cast. No one is eliminated.",
                "eliminated": None,
            })
        else:
            eliminated = max(target_counts, key=target_counts.get)
            raw_alive = await self.state.redis.get(f"game:{room_id}:alive")
            alive = json.loads(raw_alive)
            if eliminated in alive:
                alive.remove(eliminated)
            await self.state.redis.set(f"game:{room_id}:alive", json.dumps(alive))

            raw_roles = await self.state.redis.get(f"game:{room_id}:roles")
            roles = json.loads(raw_roles)
            players = await self.state.get_players(room_id)
            elim_name = players.get(eliminated, {}).get("name", eliminated)
            elim_role = roles.get(eliminated, "villager")

            await self.state.publish_update(room_id, {
                "type": "game.vote_result",
                "message": f"{elim_name} has been eliminated! They were a {elim_role}.",
                "eliminated": eliminated,
                "eliminated_name": elim_name,
                "eliminated_role": elim_role,
                "votes": dict(target_counts),
            })

        if await self._check_win(room_id):
            return

        await self._start_night(room_id)

    async def _check_win(self, room_id: str) -> bool:
        raw_alive = await self.state.redis.get(f"game:{room_id}:alive")
        alive = json.loads(raw_alive)
        raw_mafia = await self.state.redis.get(f"game:{room_id}:mafia")
        mafia = json.loads(raw_mafia)

        alive_mafia = [m for m in mafia if m in alive]
        alive_villagers = [p for p in alive if p not in mafia]

        if not alive_mafia:
            await self.state.set_state(room_id, phase="GAME_OVER")
            await self.state.cancel_timer(room_id)
            await self.state.publish_update(room_id, {
                "type": "game.over",
                "winner": "villagers",
                "message": "All Mafia have been eliminated! Villagers win!",
                "game_type": "mafia",
            })
            return True

        if len(alive_mafia) >= len(alive_villagers):
            await self.state.set_state(room_id, phase="GAME_OVER")
            await self.state.cancel_timer(room_id)
            await self.state.publish_update(room_id, {
                "type": "game.over",
                "winner": "mafia",
                "message": "Mafia outnumbers the villagers! Mafia wins!",
                "game_type": "mafia",
            })
            return True

        return False

    async def handle_timer_expiry(self, room_id: str, phase: str):
        if phase == "ROLE_REVEAL":
            await self._start_night(room_id)
        elif phase == "NIGHT":
            await self._resolve_night(room_id)
        elif phase == "DAY_DISCUSSION":
            await self._start_voting(room_id)
        elif phase == "DAY_VOTE":
            await self._resolve_day_vote(room_id)

    async def handle_answer(self, room_id: str, data: dict):
        pass  # Mafia doesn't use answer events
