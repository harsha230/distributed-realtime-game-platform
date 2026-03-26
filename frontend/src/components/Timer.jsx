import React, { useState, useEffect } from 'react';

const RADIUS = 16;
const CIRCUMFERENCE = 2 * Math.PI * RADIUS;

export default function Timer({ seconds, large = false }) {
  const [remaining, setRemaining] = useState(seconds);

  useEffect(() => {
    setRemaining(seconds);
    const interval = setInterval(() => {
      setRemaining(prev => Math.max(0, prev - 1));
    }, 1000);
    return () => clearInterval(interval);
  }, [seconds]);

  const pct = seconds > 0 ? remaining / seconds : 0;
  const offset = CIRCUMFERENCE * (1 - pct);
  const cls = pct > 0.5 ? 'good' : pct > 0.25 ? 'warning' : 'danger';

  if (large) {
    const lgRadius = 30;
    const lgCirc = 2 * Math.PI * lgRadius;
    const lgOffset = lgCirc * (1 - pct);

    return (
      <div className="timer-large">
        <div className="timer-circle-wrapper">
          <svg className="timer-circle-svg" viewBox="0 0 72 72">
            <circle className="timer-circle-bg" cx="36" cy="36" r={lgRadius} />
            <circle
              className={`timer-circle-progress ${cls}`}
              cx="36" cy="36" r={lgRadius}
              strokeDasharray={lgCirc}
              strokeDashoffset={lgOffset}
            />
          </svg>
          <div className={`timer-number ${cls}`} style={{ color: cls === 'danger' ? 'var(--red)' : cls === 'warning' ? 'var(--amber)' : 'var(--accent-cyan)' }}>
            {remaining}
          </div>
        </div>
      </div>
    );
  }

  return (
    <div className="timer-circle-container">
      <div className="timer-circle-wrapper">
        <svg className="timer-circle-svg" viewBox="0 0 40 40">
          <circle className="timer-circle-bg" cx="20" cy="20" r={RADIUS} />
          <circle
            className={`timer-circle-progress ${cls}`}
            cx="20" cy="20" r={RADIUS}
            strokeDasharray={CIRCUMFERENCE}
            strokeDashoffset={offset}
          />
        </svg>
      </div>
      <span className={`timer-text ${cls}`}>
        {remaining}s
      </span>
    </div>
  );
}
