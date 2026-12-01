# redislrn

Small Flask + Redis + Postgres app for learning Redis session management with Docker.

## What it does

- **Users** (Postgres `users` table): userid, username, email, password (bcrypt hash).
- **Auth**: register with username/email/password, login with email/password.
- **Sessions**: on login, a session is written to **both** stores:
  - **Redis** (`session:<id>`) with a TTL (`SESSION_TTL_SECONDS`, default 1800s) — the live,
    fast-lookup copy used on every authenticated request. Each access slides the TTL forward.
  - **Postgres** (`sessions` table) — a durable row that records when the session was created,
    last accessed, and (eventually) how/when it ended. This row survives even after Redis
    evicts the key.
- **Monitoring** (`monitor.py`): a separate process subscribed to Redis keyspace notifications
  (`notify-keyspace-events KEA`). It logs every key event it sees and, for `session:*` keys,
  writes a row into `session_events` tagged `origin='redis-keyspace'`. The Flask app also writes
  its own `session_events` rows tagged `origin='app'` (created/accessed/logged_out). Query
  `GET /api/sessions/events` to see both origins side by side — that's how you can tell whether
  a session's data originated from an explicit app action or from Redis expiring the key.
- **Data retention**: Redis is ephemeral by design (TTL-based cache). Postgres (`sessions` +
  `session_events`) is the retention layer — it keeps the full history regardless of what
  Redis has evicted.

## Run it

```bash
cp .env.example .env
docker compose up --build
```

This starts `postgres`, `redis` (with keyspace notifications enabled), the Flask `app`
(port 3000), and the `monitor` process (logs to its own container's stdout).

## Try it

```bash
# register
curl -s -X POST localhost:3000/api/register \
  -H 'Content-Type: application/json' \
  -d '{"username":"alice","email":"alice@example.com","password":"hunter22"}'

# login (keep the cookie jar)
curl -s -c cookies.txt -X POST localhost:3000/api/login \
  -H 'Content-Type: application/json' \
  -d '{"email":"alice@example.com","password":"hunter22"}'

# call an authenticated route
curl -s -b cookies.txt localhost:3000/api/me

# logout
curl -s -b cookies.txt -X POST localhost:3000/api/logout

# watch the audit trail (app + redis-keyspace origins)
curl -s localhost:3000/api/sessions/events | jq
```

To see TTL expiry in action: log in, lower `SESSION_TTL_SECONDS` in `.env` to something short
(e.g. `30`), restart `app`, wait past the TTL without calling `/api/me` again, then check
`docker compose logs monitor` for an `expired` event and `/api/sessions/events` for the
`redis-keyspace`-origin row plus the `sessions.end_reason = 'expired'` update.

## Notes / next steps

- Dev server only (Flask's built-in server) — put behind gunicorn + a reverse proxy for
  anything beyond local learning.
- Cookie is `httpOnly` + `SameSite=Lax` but not `Secure` — add `secure=True` once served over HTTPS.
- No rate limiting on login/register — fine for local learning, not for production.
