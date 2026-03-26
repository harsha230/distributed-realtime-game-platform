import { useState, useEffect, useRef, useCallback } from 'react';

const WS_BASE = process.env.REACT_APP_WS_URL || 'ws://localhost:8000/ws';
const RECONNECT_DELAYS = [1000, 2000, 4000, 8000, 16000];

export default function useWebSocket(roomId, playerName) {
  const [status, setStatus] = useState('disconnected');
  const [messages, setMessages] = useState([]);
  const [gameState, setGameState] = useState(null);
  const [players, setPlayers] = useState({});
  const [leaderboard, setLeaderboard] = useState([]);
  const [playerId, setPlayerId] = useState(null);
  const [wordHistory, setWordHistory] = useState([]);

  const wsRef = useRef(null);
  const reconnectAttempt = useRef(0);
  const reconnectTimer = useRef(null);

  const addMessage = useCallback((msg) => {
    setMessages(prev => [...prev.slice(-200), msg]);
  }, []);

  const connect = useCallback(() => {
    if (!roomId) return;

    const storedId = sessionStorage.getItem(`player_id_${roomId}`);
    const pid = storedId || `player-${Math.random().toString(36).slice(2, 8)}`;
    if (!storedId) sessionStorage.setItem(`player_id_${roomId}`, pid);

    const url = `${WS_BASE}/${roomId}?player_id=${pid}&name=${encodeURIComponent(playerName || pid)}`;
    const ws = new WebSocket(url);
    wsRef.current = ws;

    ws.onopen = () => {
      setStatus('connected');
      setPlayerId(pid);
      reconnectAttempt.current = 0;
    };

    ws.onmessage = (event) => {
      let data;
      try {
        data = JSON.parse(event.data);
      } catch {
        return;
      }

      switch (data.type) {
        /* ── Full state sync on connect ──────────────────────────── */
        case 'state.sync':
          setGameState(data.state);
          setPlayers(data.players || {});
          setLeaderboard(data.leaderboard || []);
          if (data.your_id) setPlayerId(data.your_id);
          break;

        /* ── Player events ───────────────────────────────────────── */
        case 'player.joined':
          setPlayers(prev => ({
            ...prev,
            [data.player_id || data.id || data.name]: {
              name: data.name,
              ...data
            }
          }));
          addMessage({ type: 'system', text: `${data.name} joined the room` });
          break;

        case 'player.left':
        case 'player.disconnected':
          setPlayers(prev => {
            const next = { ...prev };
            const key = data.player_id || data.id;
            if (key) delete next[key];
            return next;
          });
          addMessage({ type: 'system', text: `${data.name} left the room` });
          break;

        /* ── Countdown ───────────────────────────────────────────── */
        case 'game.countdown':
          setGameState(prev => ({
            ...prev,
            phase: 'COUNTDOWN',
            countdown: data.seconds,
          }));
          break;

        /* ── Trivia: question ────────────────────────────────────── */
        case 'game.question':
          setGameState(prev => ({
            ...prev,
            phase: 'QUESTION',
            question: data.question,
            question_number: data.question_number,
            total_questions: data.total_questions,
            category: data.category,
            time_limit: data.time_limit,
          }));
          break;

        /* ── Trivia: answer result ───────────────────────────────── */
        case 'game.answer_result': {
          const resultText = data.is_correct
            ? `${data.player_name} answered correctly! +${data.points_earned} pts`
            : `${data.player_name} answered incorrectly`;
          addMessage({
            type: data.is_correct ? 'correct' : 'incorrect',
            text: resultText,
          });
          if (data.leaderboard) setLeaderboard(data.leaderboard);
          break;
        }

        /* ── Trivia: reveal ──────────────────────────────────────── */
        case 'game.reveal':
          setGameState(prev => ({
            ...prev,
            phase: 'REVEAL',
            correct_answer: data.correct_answer,
          }));
          if (data.leaderboard) setLeaderboard(data.leaderboard);
          break;

        /* ── Game over ───────────────────────────────────────────── */
        case 'game.over':
          setGameState(prev => ({
            ...prev,
            phase: 'GAME_OVER',
            winner: data.winner,
          }));
          if (data.leaderboard) setLeaderboard(data.leaderboard);
          addMessage({
            type: 'system',
            text: data.message || 'Game over!',
          });
          break;

        /* ── Word chain: turn ────────────────────────────────────── */
        case 'game.turn':
          setGameState(prev => ({
            ...prev,
            phase: 'PLAYING',
            current_player: data.player_id,
            current_player_name: data.player_name,
            last_letter: data.last_letter,
            hint: data.hint,
            time_limit: data.time_limit,
          }));
          addMessage({ type: 'system', text: data.hint || `${data.player_name}'s turn` });
          break;

        /* ── Word chain: word accepted ───────────────────────────── */
        case 'game.word_accepted':
          setWordHistory(prev => [...prev.slice(-30), {
            word: data.word,
            player: data.player_name,
            points: data.points,
          }]);
          setGameState(prev => ({
            ...prev,
            last_letter: data.next_letter,
          }));
          addMessage({
            type: 'correct',
            text: `${data.player_name}: ${data.word} (+${data.points} pts)`,
          });
          if (data.leaderboard) setLeaderboard(data.leaderboard);
          break;

        /* ── Player eliminated (word chain / mafia) ──────────────── */
        case 'game.player_eliminated':
          addMessage({
            type: 'elimination',
            text: `${data.player_name} eliminated: ${data.reason}`,
          });
          break;

        /* ── Mafia: role assigned ────────────────────────────────── */
        case 'game.role_assigned':
          if (data.target_player === pid) {
            setGameState(prev => ({
              ...prev,
              phase: 'ROLE_REVEAL',
              your_role: data.role,
              role_description: data.description,
              mafia_members: data.mafia_members || null,
            }));
            addMessage({
              type: 'system',
              text: `Your role: ${data.role} -- ${data.description}`,
            });
            if (data.mafia_members) {
              const names = data.mafia_members.map(m => m.name).join(', ');
              addMessage({ type: 'system', text: `Fellow mafia: ${names}` });
            }
          }
          break;

        /* ── Mafia: night phase ──────────────────────────────────── */
        case 'game.night':
          setGameState(prev => ({
            ...prev,
            phase: 'NIGHT',
            time_limit: data.time_limit,
            candidates: data.candidates || prev?.candidates,
          }));
          addMessage({ type: 'system', text: data.message || 'Night falls...' });
          break;

        /* ── Mafia: night result ─────────────────────────────────── */
        case 'game.night_result':
          addMessage({ type: 'system', text: data.message });
          break;

        /* ── Mafia: day discussion ───────────────────────────────── */
        case 'game.day_discussion':
          setGameState(prev => ({
            ...prev,
            phase: 'DAY_DISCUSSION',
            time_limit: data.time_limit,
          }));
          addMessage({ type: 'system', text: data.message || 'Day breaks. Discuss!' });
          break;

        /* ── Mafia: day vote ─────────────────────────────────────── */
        case 'game.day_vote':
          setGameState(prev => ({
            ...prev,
            phase: 'DAY_VOTE',
            candidates: data.candidates,
            time_limit: data.time_limit,
          }));
          addMessage({ type: 'system', text: data.message || 'Vote to eliminate!' });
          break;

        /* ── Mafia: vote result ──────────────────────────────────── */
        case 'game.vote_result':
          addMessage({ type: 'elimination', text: data.message });
          break;

        /* ── Mafia: investigation result ─────────────────────────── */
        case 'game.investigation_result':
          if (data.target_player === pid) {
            addMessage({
              type: 'system',
              text: `Investigation: ${data.investigated} is ${data.is_mafia ? 'MAFIA!' : 'not mafia.'}`,
            });
          }
          break;

        /* ── Mafia: game started ─────────────────────────────────── */
        case 'game.started':
          addMessage({ type: 'system', text: data.message || 'The game has started!' });
          break;

        /* ── Game error ──────────────────────────────────────────── */
        case 'game.error':
          addMessage({ type: 'system', text: `Error: ${data.message}` });
          break;

        /* ── Chat broadcast ──────────────────────────────────────── */
        case 'chat.broadcast':
          addMessage({
            type: 'chat',
            author: data.player_name,
            text: data.message,
          });
          break;

        /* ── Timer expired (no-op client side) ───────────────────── */
        case 'timer.expired':
          break;

        /* ── Unknown message types ───────────────────────────────── */
        default:
          if (data.message) {
            addMessage({
              type: data.player_name ? 'chat' : 'system',
              author: data.player_name || null,
              text: data.message,
            });
          }
          break;
      }
    };

    ws.onclose = () => {
      setStatus('reconnecting');
      const delay = RECONNECT_DELAYS[Math.min(reconnectAttempt.current, RECONNECT_DELAYS.length - 1)];
      reconnectAttempt.current += 1;
      reconnectTimer.current = setTimeout(connect, delay);
    };

    ws.onerror = () => {
      ws.close();
    };
  }, [roomId, playerName, addMessage]);

  useEffect(() => {
    connect();
    return () => {
      if (wsRef.current) wsRef.current.close();
      if (reconnectTimer.current) clearTimeout(reconnectTimer.current);
    };
  }, [connect]);

  const sendMessage = useCallback((data) => {
    if (wsRef.current?.readyState === WebSocket.OPEN) {
      wsRef.current.send(JSON.stringify(data));
    }
  }, []);

  return {
    status,
    messages,
    gameState,
    players,
    leaderboard,
    playerId,
    wordHistory,
    sendMessage,
  };
}
