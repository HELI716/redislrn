"""Standalone process that watches Redis keyspace notifications.

It listens for key events on the database Redis assigns by default (db 0)
and, for session keys, writes an audit row tagged origin='redis-keyspace' --
as opposed to the 'app' origin the auth-service logs for actions it drove
itself (login, logout, access). An 'expired' event means the session's TTL
ran out: Redis has already dropped the key, but Postgres keeps the record,
which is the data-retention behaviour this app demonstrates.

It logs every key event it sees to stdout regardless of prefix (so cart:*
TTL activity from the cart-service is visible too), but only session:* keys
get a row written into session_events -- that table is auth-service-owned.
"""
import os
import redis
import db

REDIS_HOST = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT = int(os.environ.get("REDIS_PORT", "6379"))
REDIS_DB_INDEX = int(os.environ.get("REDIS_DB", "0"))
SESSION_KEY_PREFIX = "session:"


def handle_event(event_type, key):
    print(f"redis-event={event_type} key={key}", flush=True)

    if not key.startswith(SESSION_KEY_PREFIX):
        return

    session_id = key[len(SESSION_KEY_PREFIX):]

    if event_type == "expired":
        db.query(
            """UPDATE sessions SET ended_at = now(), end_reason = 'expired'
               WHERE session_id = %s AND ended_at IS NULL""",
            (session_id,),
        )

    db.log_event(session_id, event_type, "redis-keyspace", detail={"key": key})


def main():
    conn = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

    # Belt-and-braces: redis.conf / docker-compose already set this, but
    # make sure it's on even if the server started with different flags.
    conn.config_set("notify-keyspace-events", "KEA")

    pubsub = conn.pubsub()
    pubsub.psubscribe(f"__keyevent@{REDIS_DB_INDEX}__:*")
    print(f"monitor listening on __keyevent@{REDIS_DB_INDEX}__:*", flush=True)

    for message in pubsub.listen():
        if message["type"] != "pmessage":
            continue
        channel = message["channel"]  # e.g. __keyevent@0__:expired
        event_type = channel.split(":", 1)[1]
        key = message["data"]
        try:
            handle_event(event_type, key)
        except Exception as exc:
            print(f"failed to handle event {event_type} key={key}: {exc}", flush=True)


if __name__ == "__main__":
    main()
