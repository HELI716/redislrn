# redislrn

Small e-commerce-shaped microservice app, built for learning Docker + Redis + RabbitMQ + Kafka.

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

## Event logging / monitoring (Kafka -> Elasticsearch)

A second, independent pipeline, separate from the RabbitMQ RPC calls above:

```
auth / cart / history  --publish-->  Kafka "service-events" topic
                                            |
                                     event-indexer (consumer group "es-indexer")
                                            |
                                      Elasticsearch (events-YYYY.MM.DD, daily index)
                                            |
                                         Kibana (http://localhost:5601)
```

RabbitMQ (above) is for *synchronous request/reply* between services -- the gateway blocks
for an answer. Kafka (this pipeline) is for *one-way, replayable event logging* -- a service
fires an event and moves on, never waiting for a reply, and any number of independent
consumers could read the same durable log (here there's one: `event-indexer`). No Postgres
involved anywhere in this path; Elasticsearch is the only store, by design.

**What publishes:** `auth` (`user_registered`, `user_logged_in`, `user_logged_out`), `cart`
(`cart_item_added`, `cart_item_removed`, `cart_cleared`), `history` (`order_placed`). See
`common/events.py` -- publishing is fire-and-forget and never breaks the business request
that triggered it.

**What consumes:** `event-indexer` (`services/event-indexer`) reads `service-events` in
batches, bulk-indexes into Elasticsearch, and only commits its Kafka offsets *after* a batch
is durably indexed (at-least-once delivery -- if Elasticsearch is down, it blocks and retries
the same batch rather than silently dropping it).

### Retention design: 30 days OR 500MiB, whichever hits first

The topic (`kafka/create-topics.sh`, run once by the one-shot `kafka-init` container) is
created with:

```
retention.ms    = 2,592,000,000   (30 days)
retention.bytes = 524,288,000     (500 MiB)
segment.bytes   = 10,485,760      (10 MiB)
```

Two things worth understanding:

- **`retention.bytes` is per-partition, not per-topic.** This topic has exactly 1 partition,
  so the per-partition cap *is* the topic's total cap here. Add more partitions later and
  you'd be multiplying this budget, not sharing it.
- **Kafka only ever deletes whole, closed (*"rolled"*) segment files** -- never the single
  currently-active segment it's still writing to. The default `segment.bytes` (1 GiB) is
  bigger than our entire 500MiB budget, so with the default you'd *never* see enforcement at
  this scale -- the active segment would never even roll. Setting `segment.bytes=10MiB` means
  the log rolls into a new segment every ~10MiB, so once the topic's total size crosses
  500MiB, Kafka has plenty of old, closed, deletable segments to actually delete.

Whichever limit -- 30 days old, or 500MiB total -- is hit *first* triggers deletion of the
**oldest** segment(s). The broker checks this every 10s here (`KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS`,
default is 5 minutes -- too slow to watch in a demo).

### Watch it actually happen

```bash
# flood the topic with ~600MiB of padded synthetic events (well over the 500MiB cap)
docker compose --profile tools run --rm loadgen

# watch the topic's real on-disk size and segment count
docker compose exec kafka du -sh /tmp/kafka-logs/service-events-0/
docker compose exec kafka ls -la /tmp/kafka-logs/service-events-0/ | head -20

# ask the broker directly what it thinks the log size is
docker compose exec kafka /opt/kafka/bin/kafka-log-dirs.sh --bootstrap-server localhost:9092 --describe --topic-list service-events
```

You should see the topic's total size plateau around/under ~500MiB even though you published
~600MiB -- the oldest segments got deleted out from under you. **Where did that data actually
go?** It depends on whether `event-indexer` had already consumed-and-committed those messages
before Kafka rolled past them:

- If `event-indexer` was keeping up (the normal case -- check with the consumer-lag command
  below), every one of those events is already durably sitting in Elasticsearch. Kafka
  deleting its own copy costs you nothing -- ES is the long-term store, Kafka was only ever
  the delivery pipe.
- If `event-indexer` were stopped or badly lagging for long enough that Kafka rolled past
  messages it hadn't read yet, **those events are gone forever** -- Kafka can't hand over
  what it no longer has on disk, and Elasticsearch never got a copy either, since it only
  gets what the indexer explicitly ships it.

That second case is the real lesson, and the actual point of a "monitoring setup": **the
thing to alert on is consumer lag approaching the retention window**, not anything in
Elasticsearch itself.

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group es-indexer
```
`LAG` here is how many messages `event-indexer` hasn't read yet. If that number is small and
shrinking, you're safe. If it's large and growing, you're racing the retention window toward
permanent data loss -- in a production system this is exactly the metric you'd put an alert on.

### Explore it in Kibana

Open `http://localhost:5601` -> **Stack Management -> Data Views** -> create one matching
`events-*` (time field: `occurred_at`). Then **Discover** to browse/filter events, or build a
dashboard (count of `order_placed` over time, etc.) -- that's your monitoring setup.

### One-time host prerequisite

Elasticsearch refuses to start unless the **host's** kernel allows enough memory-mapped
areas:
```bash
sudo sysctl -w vm.max_map_count=262144
```
This resets on reboot. To make it permanent:
```bash
echo "vm.max_map_count=262144" | sudo tee -a /etc/sysctl.conf
```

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
