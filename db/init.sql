-- ============================================================
-- auth-service tables
-- ============================================================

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

-- ============================================================
-- profile-service tables
-- ============================================================

CREATE TABLE profiles (
    userid     INTEGER PRIMARY KEY REFERENCES users(userid) ON DELETE CASCADE,
    full_name  TEXT,
    phone      TEXT,
    address    TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ============================================================
-- product-service tables
-- ============================================================

CREATE TABLE products (
    id          SERIAL PRIMARY KEY,
    name        TEXT NOT NULL,
    description TEXT,
    price_cents INTEGER NOT NULL,
    stock       INTEGER NOT NULL DEFAULT 0,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO products (name, description, price_cents, stock) VALUES
    ('Mechanical Keyboard', 'Hot-swappable, brown switches', 7999, 25),
    ('USB-C Hub', '7-in-1, HDMI + 100W passthrough', 2999, 50),
    ('27" Monitor', '1440p IPS, 144Hz', 24999, 15),
    ('Webcam', '1080p with privacy shutter', 3499, 40),
    ('Desk Mat', 'XL, water-resistant surface', 1499, 100);

-- ============================================================
-- history-service tables (orders placed via checkout)
-- ============================================================

CREATE TABLE orders (
    id          SERIAL PRIMARY KEY,
    userid      INTEGER NOT NULL REFERENCES users(userid) ON DELETE CASCADE,
    total_cents INTEGER NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_orders_userid ON orders(userid);

CREATE TABLE order_items (
    id           SERIAL PRIMARY KEY,
    order_id     INTEGER NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    product_id   INTEGER NOT NULL,
    product_name TEXT NOT NULL,
    qty          INTEGER NOT NULL,
    price_cents  INTEGER NOT NULL
);

CREATE INDEX idx_order_items_order_id ON order_items(order_id);
