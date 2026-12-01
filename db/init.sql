-- Users: durable identity store (source of truth for credentials)
CREATE TABLE users (
    userid        SERIAL PRIMARY KEY,
    username      VARCHAR(50) UNIQUE NOT NULL,
    email         VARCHAR(255) UNIQUE NOT NULL,
    password_hash TEXT NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Sessions: durable audit record of every session issued.
-- Redis holds the live/active copy (with TTL); this table retains
-- the history even after Redis evicts the key.
CREATE TABLE sessions (
    session_id       UUID PRIMARY KEY,
    userid           INTEGER NOT NULL REFERENCES users(userid) ON DELETE CASCADE,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_accessed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at       TIMESTAMPTZ NOT NULL,
    ended_at         TIMESTAMPTZ,
    end_reason       VARCHAR(20),        -- 'logout' | 'expired' | NULL (still active)
    ip_address       VARCHAR(45),
    user_agent       TEXT
);

CREATE INDEX idx_sessions_userid ON sessions(userid);

-- Event log: every session lifecycle event, tagged with its origin so
-- you can tell app-driven actions apart from Redis-originated (TTL expiry)
-- events picked up via keyspace notifications.
CREATE TABLE session_events (
    id           BIGSERIAL PRIMARY KEY,
    session_id   UUID,
    userid       INTEGER,
    event_type   VARCHAR(30) NOT NULL,  -- created | accessed | logged_out | expired | ...
    origin       VARCHAR(30) NOT NULL,  -- 'app' | 'redis-keyspace'
    detail       JSONB,
    occurred_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_session_events_session_id ON session_events(session_id);
CREATE INDEX idx_session_events_occurred_at ON session_events(occurred_at DESC);
