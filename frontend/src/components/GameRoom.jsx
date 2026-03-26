import React, { useState, useRef, useEffect, useMemo } from 'react';
import { useParams, useSearchParams, Link } from 'react-router-dom';
import useWebSocket from '../hooks/useWebSocket';
import Leaderboard from './Leaderboard';
import Chat from './Chat';
import Timer from './Timer';

/* ── Helper: deterministic avatar color from a string ───────────── */
const AVATAR_COLORS = [
  '#7c3aed', '#06b6d4', '#10b981', '#f59e0b',
  '#ef4444', '#ec4899', '#3b82f6', '#8b5cf6',
  '#14b8a6', '#f97316', '#6366f1', '#d946ef',
];

function avatarColor(str) {
  let hash = 0;
  for (let i = 0; i < (str || '').length; i++) {
    hash = str.charCodeAt(i) + ((hash << 5) - hash);
  }
  return AVATAR_COLORS[Math.abs(hash) % AVATAR_COLORS.length];
}

function avatarInitial(name) {
  return (name || '?')[0].toUpperCase();
}

/* ── Confetti effect component ──────────────────────────────────── */
function Confetti() {
  const particles = useMemo(() => {
    const colors = ['#7c3aed', '#06b6d4', '#f59e0b', '#ef4444', '#10b981', '#ec4899', '#3b82f6', '#fbbf24'];
    return Array.from({ length: 50 }, (_, i) => ({
      id: i,
      left: Math.random() * 100,
      color: colors[i % colors.length],
      delay: Math.random() * 3,
      duration: 2 + Math.random() * 3,
      size: 4 + Math.random() * 8,
      rotation: Math.random() * 360,
    }));
  }, []);

  return (
    <div className="confetti-container">
      {particles.map(p => (
        <div
          key={p.id}
          className="confetti-particle"
          style={{
            left: `${p.left}%`,
            top: '-10px',
            width: p.size,
            height: p.size * 0.6,
            backgroundColor: p.color,
            animationDuration: `${p.duration}s`,
            animationDelay: `${p.delay}s`,
            transform: `rotate(${p.rotation}deg)`,
          }}
        />
      ))}
    </div>
  );
}

/* ══════════════════════════════════════════════════════════════════
   GAME ROOM — Main Component
   ══════════════════════════════════════════════════════════════════ */
export default function GameRoom() {
  const { roomId } = useParams();
  const [searchParams] = useSearchParams();
  const playerName = searchParams.get('name') || sessionStorage.getItem('player_name') || 'Anonymous';

  const {
    status, messages, gameState, players,
    leaderboard, playerId, wordHistory, sendMessage,
  } = useWebSocket(roomId, playerName);

  const phase = gameState?.phase || 'LOBBY';
  const isHost = gameState?.host === playerName;
  const gameType = gameState?.game_type || 'trivia';

  function handleStartGame() {
    sendMessage({ type: 'game.start', total_questions: 10 });
  }

  function handleSubmitAnswer(text) {
    if (gameType === 'word_chain') {
      sendMessage({ type: 'game.word', word: text });
    } else if (gameType === 'mafia') {
      if (phase === 'DAY_VOTE') {
        sendMessage({ type: 'game.vote', target: text, vote_type: 'day' });
      } else if (phase === 'NIGHT') {
        const role = gameState?.your_role;
        const voteType =
          role === 'mafia' ? 'night_kill' :
          role === 'doctor' ? 'doctor_protect' :
          role === 'detective' ? 'detective_investigate' : 'day';
        sendMessage({ type: 'game.vote', target: text, vote_type: voteType });
      } else {
        sendMessage({ type: 'chat.message', message: text });
      }
    } else {
      sendMessage({ type: 'game.answer', answer: text });
    }
  }

  function handleVote(targetId) {
    if (phase === 'DAY_VOTE') {
      sendMessage({ type: 'game.vote', target: targetId, vote_type: 'day' });
    } else if (phase === 'NIGHT') {
      const role = gameState?.your_role;
      const voteType =
        role === 'mafia' ? 'night_kill' :
        role === 'doctor' ? 'doctor_protect' :
        role === 'detective' ? 'detective_investigate' : 'day';
      sendMessage({ type: 'game.vote', target: targetId, vote_type: voteType });
    }
  }

  function handleChat(text) {
    sendMessage({ type: 'chat.message', message: text });
  }

  const isNightMode = phase === 'NIGHT';

  return (
    <div className={`game-room ${isNightMode ? 'night-mode' : ''}`}>
      {/* Connection indicator */}
      <div className={`connection-status ${status}`}>
        <span className="status-dot" />
        {status === 'connected' ? 'Connected' : status === 'reconnecting' ? 'Reconnecting...' : 'Disconnected'}
      </div>

      {/* Header */}
      <div className="game-header">
        <div className="game-header-left">
          <Link to="/" className="back-btn" title="Back to lobby">
            <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.5" strokeLinecap="round" strokeLinejoin="round">
              <polyline points="15 18 9 12 15 6" />
            </svg>
          </Link>
          <h2>{roomId}</h2>
        </div>
        <div className="game-header-right">
          {(phase === 'QUESTION' || phase === 'PLAYING' || phase === 'DAY_VOTE' || phase === 'DAY_DISCUSSION' || phase === 'NIGHT') && gameState?.time_limit && (
            <Timer
              seconds={gameState.time_limit}
              key={`${phase}-${gameState?.question_number || ''}-${gameState?.current_player || ''}`}
            />
          )}
          <span className={`phase-badge phase-${phase}`}>
            {phase.replace(/_/g, ' ')}
          </span>
        </div>
      </div>

      {/* Main game content */}
      <div className="game-main">
        <div className="game-content">
          {phase === 'LOBBY' && (
            <LobbyView
              players={players}
              playerId={playerId}
              isHost={isHost}
              gameType={gameType}
              onStart={handleStartGame}
            />
          )}
          {phase === 'COUNTDOWN' && (
            <CountdownView countdown={gameState?.countdown} />
          )}
          {phase === 'QUESTION' && (
            <QuestionView gameState={gameState} />
          )}
          {phase === 'REVEAL' && (
            <RevealView gameState={gameState} />
          )}
          {phase === 'GAME_OVER' && (
            <GameOverView leaderboard={leaderboard} gameState={gameState} />
          )}
          {phase === 'PLAYING' && (
            <WordChainView gameState={gameState} playerId={playerId} wordHistory={wordHistory} />
          )}
          {phase === 'ROLE_REVEAL' && (
            <RoleRevealView gameState={gameState} />
          )}
          {phase === 'NIGHT' && (
            <NightView gameState={gameState} playerId={playerId} onVote={handleVote} />
          )}
          {phase === 'DAY_DISCUSSION' && (
            <DayDiscussionView />
          )}
          {phase === 'DAY_VOTE' && (
            <DayVoteView gameState={gameState} onVote={handleVote} />
          )}
        </div>

        {/* Answer input */}
        {phase !== 'LOBBY' && phase !== 'GAME_OVER' && phase !== 'COUNTDOWN' && phase !== 'ROLE_REVEAL' && (
          <AnswerInput
            phase={phase}
            gameType={gameType}
            gameState={gameState}
            playerId={playerId}
            onSubmit={handleSubmitAnswer}
          />
        )}
      </div>

      {/* Sidebar */}
      <div className="sidebar">
        <Leaderboard entries={leaderboard} playerId={playerId} players={players} />
        <Chat messages={messages} onSend={handleChat} />
      </div>
    </div>
  );
}

/* ══════════════════════════════════════════════════════════════════
   SUB-VIEWS
   ══════════════════════════════════════════════════════════════════ */

function LobbyView({ players, playerId, isHost, gameType, onStart }) {
  const playerList = Object.entries(players);
  const gameNames = {
    trivia: 'Live Trivia',
    word_chain: 'Word Chain',
    mafia: 'Mafia / Werewolf',
  };

  return (
    <div className="lobby-waiting">
      <div className="lobby-waiting-inner">
        <h3>Waiting for Players</h3>
        <p className="lobby-game-type">{gameNames[gameType] || gameType}</p>
        <p className="lobby-share-hint">Share this URL to invite others</p>

        <div className="player-list">
          {playerList.map(([pid, info]) => {
            const name = typeof info === 'object' ? info.name : pid;
            return (
              <span
                key={pid}
                className={`player-chip ${pid === playerId ? 'you' : ''}`}
              >
                {name}
                {pid === playerId && ' (you)'}
              </span>
            );
          })}
          {playerList.length === 0 && (
            <span style={{ color: 'var(--text-muted)', fontSize: '0.85rem' }}>
              Waiting for connections...
            </span>
          )}
        </div>

        {isHost && playerList.length >= 1 && (
          <button className="btn btn-primary btn-large" onClick={onStart}>
            <svg width="18" height="18" viewBox="0 0 24 24" fill="currentColor">
              <polygon points="5 3 19 12 5 21 5 3" />
            </svg>
            Start Game
          </button>
        )}
        {!isHost && (
          <p className="lobby-host-hint">Waiting for the host to start the game...</p>
        )}
      </div>
    </div>
  );
}


function CountdownView({ countdown }) {
  const [count, setCount] = useState(countdown || 3);

  useEffect(() => {
    if (countdown != null) setCount(countdown);
    const timer = setInterval(() => setCount(c => Math.max(0, c - 1)), 1000);
    return () => clearInterval(timer);
  }, [countdown]);

  return (
    <div className="countdown-display">
      <div className="countdown-number" key={count}>
        {count || 'GO!'}
      </div>
      <div className="countdown-label">Get Ready</div>
    </div>
  );
}


function QuestionView({ gameState }) {
  const qNum = Number(gameState?.question_number) || 1;
  const total = Number(gameState?.total_questions) || 10;

  // Build progress dots (max 15 visible)
  const showDots = total <= 15;

  return (
    <div className="question-card">
      <div className="question-card-inner">
        {gameState?.category && (
          <div className="question-category">{gameState.category}</div>
        )}

        {showDots ? (
          <div className="question-progress">
            {Array.from({ length: total }, (_, i) => (
              <div
                key={i}
                className={`question-dot ${i + 1 === qNum ? 'active' : i + 1 < qNum ? 'answered' : ''}`}
              />
            ))}
          </div>
        ) : (
          <div className="question-number-text">
            Question {qNum} of {total}
          </div>
        )}

        <div className="question-text">{gameState?.question}</div>

        {gameState?.time_limit && (
          <Timer seconds={gameState.time_limit} large key={`q-${qNum}`} />
        )}

        <div className="question-hint">Type your answer below</div>
      </div>
    </div>
  );
}


function RevealView({ gameState }) {
  return (
    <div className="reveal-card">
      <div className="reveal-card-inner">
        <div className="reveal-label">The correct answer was</div>
        <div className="reveal-answer">{gameState?.correct_answer}</div>
        <div className="reveal-next">Next question coming up...</div>
      </div>
    </div>
  );
}


function GameOverView({ leaderboard, gameState }) {
  const winner = leaderboard?.[0];

  return (
    <div className="game-over-display">
      <Confetti />
      <div className="game-over-inner">
        <div className="game-over-crown">
          <svg width="56" height="56" viewBox="0 0 24 24" fill="none" stroke="url(#crownGrad)" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round">
            <defs>
              <linearGradient id="crownGrad" x1="0" y1="0" x2="1" y2="1">
                <stop offset="0%" stopColor="#fbbf24" />
                <stop offset="100%" stopColor="#f59e0b" />
              </linearGradient>
            </defs>
            <path d="M2 20h20M4 17l2-12 4 5 2-7 2 7 4-5 2 12" />
          </svg>
        </div>
        <h2 className="game-over-title">Game Over!</h2>
        {winner && (
          <div className="game-over-winner">
            {winner.player} wins with {winner.score} pts!
          </div>
        )}
        <div className="game-over-scores">
          {leaderboard.map((entry, i) => (
            <div key={entry.player} className="game-over-entry">
              <span className="rank-num">{i + 1}</span>
              <span className="player-name">{entry.player}</span>
              <span className="player-score">{entry.score}</span>
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}


function WordChainView({ gameState, playerId, wordHistory }) {
  const isYourTurn = gameState?.current_player === playerId;

  return (
    <div className="word-chain-card">
      <div className="word-chain-inner">
        <div className="word-chain-label">Word Chain</div>

        <div className={`word-chain-turn ${isYourTurn ? 'your-turn' : ''}`}>
          {isYourTurn ? 'Your Turn!' : `${gameState?.current_player_name || 'Someone'}'s Turn`}
        </div>

        {gameState?.last_letter && (
          <div className="word-chain-letter-display">
            <div className="word-chain-letter-label">Next letter</div>
            <div className="word-chain-letter">
              {gameState.last_letter.toUpperCase()}
            </div>
          </div>
        )}

        {isYourTurn && gameState?.hint && (
          <div className="word-chain-hint">{gameState.hint}</div>
        )}

        {gameState?.time_limit && (
          <div style={{ marginTop: 20 }}>
            <Timer seconds={gameState.time_limit} large key={`wc-${gameState?.current_player}`} />
          </div>
        )}

        {wordHistory.length > 0 && (
          <div className="word-chain-history">
            {wordHistory.map((w, i) => (
              <span key={i} className="word-chain-word">{w.word}</span>
            ))}
          </div>
        )}
      </div>
    </div>
  );
}


function RoleRevealView({ gameState }) {
  const role = gameState?.your_role || 'villager';
  const roleClass = `role-${role.toLowerCase()}`;

  return (
    <div className="mafia-card">
      <div className="mafia-card-inner">
        <div className="mafia-label">Mafia</div>
        <div className="role-reveal-title">Your Role</div>
        <div className={`role-name ${roleClass}`}>
          {role.charAt(0).toUpperCase() + role.slice(1)}
        </div>
        {gameState?.role_description && (
          <div className="role-description">{gameState.role_description}</div>
        )}
        {gameState?.mafia_members && (
          <div style={{ marginTop: 16, fontSize: '0.85rem', color: 'var(--red-bright)' }}>
            Fellow mafia: {gameState.mafia_members.map(m => m.name).join(', ')}
          </div>
        )}
      </div>
    </div>
  );
}


function NightView({ gameState, playerId, onVote }) {
  const role = gameState?.your_role || 'villager';
  const canAct = role === 'mafia' || role === 'doctor' || role === 'detective';

  const actionText = {
    mafia: 'Choose someone to eliminate',
    doctor: 'Choose someone to protect',
    detective: 'Choose someone to investigate',
    villager: 'Close your eyes and wait...',
  };

  return (
    <div className="mafia-card mafia-night">
      <div className="mafia-card-inner">
        <div className="mafia-label">Night Phase</div>
        <div className="night-moon">
          <svg width="48" height="48" viewBox="0 0 24 24" fill="none" stroke="#c4b5fd" strokeWidth="1.5" strokeLinecap="round">
            <path d="M21 12.79A9 9 0 1 1 11.21 3 7 7 0 0 0 21 12.79z" />
          </svg>
        </div>
        <div className="night-title">Night Falls</div>
        <div className="night-subtitle">{actionText[role] || actionText.villager}</div>

        {canAct && gameState?.candidates && (
          <div className="vote-grid" style={{ marginTop: 24 }}>
            {gameState.candidates.map(c => (
              <VoteCard key={c.id} candidate={c} onVote={onVote} />
            ))}
          </div>
        )}
      </div>
    </div>
  );
}


function DayDiscussionView() {
  return (
    <div className="mafia-card">
      <div className="mafia-card-inner">
        <div className="mafia-label">Mafia</div>
        <div style={{ marginBottom: 12 }}>
          <svg width="48" height="48" viewBox="0 0 24 24" fill="none" stroke="#fbbf24" strokeWidth="1.5" strokeLinecap="round">
            <circle cx="12" cy="12" r="5" />
            <line x1="12" y1="1" x2="12" y2="3" />
            <line x1="12" y1="21" x2="12" y2="23" />
            <line x1="4.22" y1="4.22" x2="5.64" y2="5.64" />
            <line x1="18.36" y1="18.36" x2="19.78" y2="19.78" />
            <line x1="1" y1="12" x2="3" y2="12" />
            <line x1="21" y1="12" x2="23" y2="12" />
            <line x1="4.22" y1="19.78" x2="5.64" y2="18.36" />
            <line x1="18.36" y1="5.64" x2="19.78" y2="4.22" />
          </svg>
        </div>
        <div className="day-title">Day Phase</div>
        <div className="day-subtitle">Discuss who you think the mafia is. Use the chat!</div>
      </div>
    </div>
  );
}


function DayVoteView({ gameState, onVote }) {
  return (
    <div className="mafia-card">
      <div className="mafia-card-inner">
        <div className="mafia-label">Mafia</div>
        <div className="vote-title">Vote to Eliminate</div>

        {gameState?.candidates && gameState.candidates.length > 0 ? (
          <div className="vote-grid">
            {gameState.candidates.map(c => (
              <VoteCard key={c.id} candidate={c} onVote={onVote} />
            ))}
          </div>
        ) : (
          <div style={{ color: 'var(--text-muted)', fontSize: '0.85rem' }}>
            Type a player name below to vote
          </div>
        )}
      </div>
    </div>
  );
}


function VoteCard({ candidate, onVote }) {
  const [selected, setSelected] = useState(false);
  const color = avatarColor(candidate.name || candidate.id);

  function handleClick() {
    setSelected(true);
    onVote(candidate.id);
    setTimeout(() => setSelected(false), 1500);
  }

  return (
    <div
      className={`vote-player-card ${selected ? 'selected' : ''}`}
      onClick={handleClick}
    >
      <div className="vote-avatar" style={{ backgroundColor: color }}>
        {avatarInitial(candidate.name || candidate.id)}
      </div>
      <div className="vote-player-name">{candidate.name || candidate.id}</div>
    </div>
  );
}


function AnswerInput({ phase, gameType, gameState, playerId, onSubmit }) {
  const [value, setValue] = useState('');
  const inputRef = useRef(null);

  useEffect(() => {
    inputRef.current?.focus();
  }, [phase]);

  function handleSubmit(e) {
    e.preventDefault();
    if (!value.trim()) return;
    onSubmit(value.trim());
    setValue('');
  }

  let placeholder = 'Type your answer...';
  if (gameType === 'word_chain') {
    if (gameState?.current_player === playerId) {
      placeholder = `Type a word starting with "${(gameState?.last_letter || '').toUpperCase()}"`;
    } else {
      placeholder = 'Waiting for your turn...';
    }
  } else if (gameType === 'mafia') {
    if (phase === 'DAY_VOTE') placeholder = 'Type a player name to vote...';
    else if (phase === 'NIGHT') placeholder = 'Type a player name for your action...';
    else placeholder = 'Chat with other players...';
  }

  const isDisabled =
    (gameType === 'word_chain' && gameState?.current_player !== playerId && phase === 'PLAYING') ||
    (phase === 'REVEAL');

  return (
    <div className="answer-input-area">
      <form className="answer-input-form" onSubmit={handleSubmit}>
        <input
          ref={inputRef}
          type="text"
          value={value}
          onChange={e => setValue(e.target.value)}
          placeholder={placeholder}
          autoComplete="off"
          disabled={isDisabled}
          style={isDisabled ? { opacity: 0.5 } : {}}
        />
        <button type="submit" className="submit-btn" disabled={isDisabled || !value.trim()}>
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.5" strokeLinecap="round" strokeLinejoin="round">
            <line x1="22" y1="2" x2="11" y2="13" />
            <polygon points="22 2 15 22 11 13 2 9 22 2" />
          </svg>
        </button>
      </form>
    </div>
  );
}
