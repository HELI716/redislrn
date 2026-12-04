# redislrn

Small e-commerce-shaped microservice app, built for learning Docker + Redis + RabbitMQ.

## Architecture

```
                         ┌─────────────┐
   client (curl/browser) │ api-gateway │  <-- only HTTP-facing service, port 8090
                         └──────┬──────┘
                                │  RPC over RabbitMQ (request/reply, one queue per service)
          ┌──────────┬──────────┼──────────┬──────────┐
          │          │          │          │          │
      auth_queue profile_queue product_queue cart_queue history_queue
          │          │          │          │          │
        auth      profile    product      cart      history
      (Postgres  (Postgres  (Postgres   (Redis)   (Postgres
      + Redis)              )                      )
                                                              monitor (Redis keyspace watcher)
```

- **api-gateway** — the single entry point for clients. Holds no DB/Redis clients of its
  own; every request becomes an RPC call over RabbitMQ to the service that owns that data.
- **auth** — users, login/logout, sessions. Same Redis-TTL + Postgres-audit-trail design as
  the original single-service version of this project (see "Sessions" below).
- **profile** — per-user profile (name/phone/address), Postgres `profiles` table.
- **product** — product catalog, Postgres `products` table (seeded with 5 sample items).
- **cart** — shopping cart, stored as a Redis hash per user (`cart:<userid>`) with a TTL
  (cart abandonment window, default 7 days).
- **history** — orders placed via checkout, Postgres `orders` + `order_items`.
- **monitor** — subscribes to Redis keyspace notifications, independent of all of the above.

Every backend service (auth/profile/product/cart/history) is a plain Python process
consuming one durable RabbitMQ queue named after itself — no HTTP server, no direct
exposure. `common/rpc.py` implements the classic "RPC over AMQP" pattern: the gateway opens
an exclusive, anonymous reply queue per call, publishes `{action, payload}` to the target
service's queue with `reply_to` + `correlation_id` set, and blocks until the matching reply
arrives (or times out after 10s, surfaced to the client as a 504).

## Sessions (auth service)

- **Redis** (`session:<id>`, TTL `SESSION_TTL_SECONDS`, default 1800s) — the live, fast
  cache checked on every authenticated request. Every access slides the TTL forward.
- **Postgres** (`sessions` table) — durable record of every session: created, last
  accessed, and how/when it ended. Survives Redis evicting the key.
- **`session_events`** — every lifecycle event, tagged `origin`: `'app'` when the auth
  service logged it itself (created/accessed/logged_out), `'redis-keyspace'` when the
  separate `monitor` process caught it straight from Redis's own notifications
  (set/expire/del/expired). An `expired` event with no matching `app` event means Redis
  alone ended that session via TTL — nobody logged out.

## Run it

```bash
cp .env.example .env    # only if you don't already have one
docker compose up --build -d
docker compose ps       # everything should be Up / healthy
```

Gateway listens on **`localhost:8090`** (mapped to container port 8080 — 8080 was taken by
something else on this machine; change the host-side port in `docker-compose.yml` if you'd
rather use a different one).

RabbitMQ's management UI is at `http://localhost:15672` (login: the `RABBITMQ_USER` /
`RABBITMQ_PASSWORD` from your `.env`, default `redislrn` / `redislrn`) — useful for watching
queues, consumer counts, and message rates while you test.

**First run only:** `db/init.sql` seeds the schema automatically, but only on a *fresh*
Postgres volume. If you're reusing a volume from an earlier version of this project that
only had the auth tables, apply the new tables once by hand:
```bash
docker compose exec -T postgres psql -U redislrn -d redislrn < db/init.sql
```
(Safe to run more than once — seed data insert is guarded; table creation will error on
tables that already exist, which is expected and harmless, or drop the volume with
`docker compose down -v` for a clean slate instead.)

## Try it

```bash
# register + login (cookie carries the session through the gateway)
curl -s -X POST localhost:8090/api/auth/register -H 'Content-Type: application/json' \
  -d '{"username":"bob","email":"bob@example.com","password":"hunter22"}'
curl -s -c cookies.txt -X POST localhost:8090/api/auth/login -H 'Content-Type: application/json' \
  -d '{"email":"bob@example.com","password":"hunter22"}'

# profile
curl -s -b cookies.txt -X PUT localhost:8090/api/profile -H 'Content-Type: application/json' \
  -d '{"full_name":"Bob Builder","phone":"555-1234","address":"123 Main St"}'
curl -s -b cookies.txt localhost:8090/api/profile

# browse products
curl -s localhost:8090/api/products

# add to cart, check out, see order history
curl -s -b cookies.txt -X POST localhost:8090/api/cart/items -H 'Content-Type: application/json' \
  -d '{"product_id":1,"qty":2}'
curl -s -b cookies.txt localhost:8090/api/cart
curl -s -b cookies.txt -X POST localhost:8090/api/checkout
curl -s -b cookies.txt localhost:8090/api/orders

# logout, audit trail
curl -s -b cookies.txt -X POST localhost:8090/api/auth/logout
curl -s localhost:8090/api/sessions/events | python3 -m json.tool
```

## Endpoints

| Method | Path | Auth | Backs onto |
|---|---|---|---|
| POST | `/api/auth/register` | — | auth |
| POST | `/api/auth/login` | — | auth |
| POST | `/api/auth/logout` | cookie | auth |
| GET | `/api/auth/me` | cookie | auth |
| GET | `/api/sessions/events` | — | auth |
| GET | `/api/profile` | cookie | profile |
| PUT | `/api/profile` | cookie | profile |
| GET | `/api/products` | — | product |
| GET | `/api/products/<id>` | — | product |
| GET | `/api/cart` | cookie | cart |
| POST | `/api/cart/items` | cookie | cart |
| DELETE | `/api/cart/items/<product_id>` | cookie | cart |
| POST | `/api/checkout` | cookie | cart → product → history |
| GET | `/api/orders` | cookie | history |

## Notes / next steps

- Dev servers only (Flask's built-in server, no production WSGI) — fine for learning, not
  for anything real.
- Gateway cookie is `httpOnly` + `SameSite=Lax` but not `Secure` — add `secure=True` once
  served over HTTPS.
- Each RPC call opens a fresh RabbitMQ connection; fine at this scale, a connection pool
  would be the first thing to add under real load.
- No rate limiting, no horizontal scaling of services (though the RPC pattern already
  supports it — start a second `auth` container and RabbitMQ will round-robin requests
  across both consumers on the same queue).
