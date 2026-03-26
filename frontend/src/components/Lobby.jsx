import React, { useState, useEffect } from 'react';
import { useNavigate } from 'react-router-dom';

const API_BASE = process.env.REACT_APP_API_URL || 'http://localhost:8000';

const GAME_TYPE_META = {
  trivia: { label: 'Live Trivia', icon: '?', color: '#8b5cf6' },
  word_chain: { label: 'Word Chain', icon: '\u26d3', color: '#06b6d4' },
  mafia: { label: 'Mafia', icon: '\ud83d\udd76', color: '#ef4444' },
};

export default function Lobby() {
  const [rooms, setRooms] = useState([]);
  const [playerName, setPlayerName] = useState(
    () => sessionStorage.getItem('player_name') || ''
  );
  const [gameType, setGameType] = useState('trivia');
  const [loading, setLoading] = useState(false);
  const [nameError, setNameError] = useState(false);
  const navigate = useNavigate();

  useEffect(() => {
    fetchRooms();
    const interval = setInterval(fetchRooms, 3000);
    return () => clearInterval(interval);
  }, []);

  async function fetchRooms() {
    try {
      const res = await fetch(`${API_BASE}/rooms`);
      if (res.ok) setRooms(await res.json());
    } catch {
      // API not available
    }
  }

  async function createRoom() {
    if (!playerName.trim()) {
      setNameError(true);
      return;
    }
    setNameError(false);
    sessionStorage.setItem('player_name', playerName);
    setLoading(true);

    try {
      const res = await fetch(`${API_BASE}/rooms`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          game_type: gameType,
          host: playerName,
        }),
      });
      const room = await res.json();
      navigate(`/room/${room.room_id}?name=${encodeURIComponent(playerName)}`);
    } catch (err) {
      console.error('Failed to create room:', err);
    } finally {
      setLoading(false);
    }
  }

  function joinRoom(roomId) {
    if (!playerName.trim()) {
      setNameError(true);
      document.querySelector('.create-room input')?.focus();
      return;
    }
    setNameError(false);
    sessionStorage.setItem('player_name', playerName);
    navigate(`/room/${roomId}?name=${encodeURIComponent(playerName)}`);
  }

  return (
    <div className="lobby">
      {/* Hero */}
      <div className="lobby-header">
        <h1>Realtime Game Platform</h1>
        <p>
          Distributed multiplayer games powered by WebSockets, Kafka, and Redis.
          Create a room or join an existing one to play.
        </p>
      </div>

      {/* Create Room */}
      <div className="create-room">
        <div className="create-room-card">
          <div className="field">
            <label>Your Name</label>
            <input
              type="text"
              value={playerName}
              onChange={e => { setPlayerName(e.target.value); setNameError(false); }}
              placeholder="Enter your name"
              maxLength={20}
              style={nameError ? { borderColor: 'var(--red)', boxShadow: '0 0 0 3px var(--glow-red)' } : {}}
            />
          </div>
          <div className="field">
            <label>Game Type</label>
            <select value={gameType} onChange={e => setGameType(e.target.value)}>
              <option value="trivia">Live Trivia</option>
              <option value="word_chain">Word Chain</option>
              <option value="mafia">Mafia / Werewolf</option>
            </select>
          </div>
          <button
            className="btn btn-primary"
            onClick={createRoom}
            disabled={loading}
          >
            {loading ? (
              <span>Creating...</span>
            ) : (
              <>
                <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.5" strokeLinecap="round">
                  <line x1="12" y1="5" x2="12" y2="19" />
                  <line x1="5" y1="12" x2="19" y2="12" />
                </svg>
                Create Room
              </>
            )}
          </button>
        </div>
      </div>

      {/* Room List */}
      <div className="room-list">
        {rooms.length > 0 && (
          <div className="room-list-title">
            Active Rooms ({rooms.length})
          </div>
        )}

        {rooms.length === 0 ? (
          <div className="no-rooms">
            <div className="no-rooms-icon">
              <svg width="48" height="48" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" opacity="0.3">
                <rect x="3" y="3" width="18" height="18" rx="2" />
                <path d="M12 8v4M12 16h.01" />
              </svg>
            </div>
            <p>No active rooms yet. Create one to get started!</p>
          </div>
        ) : (
          rooms.map(room => {
            const meta = GAME_TYPE_META[room.game_type] || GAME_TYPE_META.trivia;
            return (
              <div
                key={room.room_id}
                className="room-card"
                onClick={() => joinRoom(room.room_id)}
              >
                <div className="room-info">
                  <h3>{room.room_id}</h3>
                  <div className="room-meta">
                    <span className={`badge badge-${room.game_type}`}>
                      {meta.label}
                    </span>
                    <span>Host: {room.host}</span>
                    <span className="room-players-count">
                      <span className="dot" />
                      {room.player_count} player{room.player_count !== 1 ? 's' : ''}
                    </span>
                  </div>
                </div>
                <button
                  className="btn btn-secondary"
                  onClick={e => { e.stopPropagation(); joinRoom(room.room_id); }}
                >
                  Join
                </button>
              </div>
            );
          })
        )}
      </div>
    </div>
  );
}
