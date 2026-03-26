import React, { useState, useRef, useEffect } from 'react';

export default function Chat({ messages = [], onSend }) {
  const [input, setInput] = useState('');
  const bottomRef = useRef(null);

  useEffect(() => {
    bottomRef.current?.scrollIntoView({ behavior: 'smooth' });
  }, [messages]);

  function handleSubmit(e) {
    e.preventDefault();
    if (!input.trim()) return;
    onSend(input.trim());
    setInput('');
  }

  return (
    <div className="chat-panel">
      <div className="chat-header">
        <span className="chat-header-title">Chat</span>
      </div>
      <div className="chat-messages">
        {messages.length === 0 && (
          <div style={{ fontSize: '0.75rem', color: 'var(--text-muted)', padding: '12px 0' }}>
            No messages yet...
          </div>
        )}
        {messages.map((msg, i) => (
          <div key={i} className={`chat-message ${msg.type || ''}`}>
            {msg.author && <span className="author">{msg.author}:</span>}
            {' '}{msg.text}
          </div>
        ))}
        <div ref={bottomRef} />
      </div>
      <div className="chat-input-area">
        <form onSubmit={handleSubmit}>
          <input
            type="text"
            value={input}
            onChange={e => setInput(e.target.value)}
            placeholder="Send a message..."
            autoComplete="off"
          />
        </form>
      </div>
    </div>
  );
}
