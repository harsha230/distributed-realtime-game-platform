import React, { useRef, useEffect, useState } from 'react';

export default function Leaderboard({ entries = [], playerId, players = {} }) {
  const [prevScores, setPrevScores] = useState({});
  const [changes, setChanges] = useState({});
  const prevEntriesRef = useRef(entries);

  useEffect(() => {
    const prev = {};
    prevEntriesRef.current.forEach(e => { prev[e.player] = e.score; });

    const newChanges = {};
    entries.forEach(e => {
      if (prev[e.player] !== undefined && e.score > prev[e.player]) {
        newChanges[e.player] = e.score - prev[e.player];
      }
    });

    if (Object.keys(newChanges).length > 0) {
      setChanges(newChanges);
      const timer = setTimeout(() => setChanges({}), 2000);
      prevEntriesRef.current = entries;
      return () => clearTimeout(timer);
    }

    prevEntriesRef.current = entries;
  }, [entries]);

  function getPlayerName(id) {
    const player = players[id];
    if (player && typeof player === 'object') return player.name || id;
    return id;
  }

  if (entries.length === 0) {
    return (
      <div className="leaderboard">
        <div className="leaderboard-header">
          <span className="leaderboard-title">Leaderboard</span>
        </div>
        <div style={{ fontSize: '0.75rem', color: 'var(--text-muted)', padding: '8px 0' }}>
          No scores yet
        </div>
      </div>
    );
  }

  return (
    <div className="leaderboard">
      <div className="leaderboard-header">
        <span className="leaderboard-title">Leaderboard</span>
      </div>
      <div className="leaderboard-entries">
        {entries.map((entry, i) => {
          const name = getPlayerName(entry.player);
          const isYou = entry.player === playerId;
          const rankClass = i === 0 ? 'rank-1' : i === 1 ? 'rank-2' : i === 2 ? 'rank-3' : 'rank-other';
          const change = changes[entry.player];

          return (
            <div key={entry.player} className={`leaderboard-entry ${isYou ? 'is-you' : ''}`}>
              <span className={`leaderboard-rank ${rankClass}`}>
                {i + 1}
              </span>
              <span className={`leaderboard-name ${isYou ? 'is-you' : ''}`}>
                {name}
                {isYou && <span className="leaderboard-you-badge"> YOU</span>}
              </span>
              <span className="leaderboard-score">{entry.score}</span>
              {change && (
                <span className="leaderboard-points-change">+{change}</span>
              )}
            </div>
          );
        })}
      </div>
    </div>
  );
}
