import os
import json
import time
import uuid
from datetime import datetime, timedelta, timezone

from redis_client import redis_client
import db

SESSION_TTL_SECONDS = int(os.environ.get("SESSION_TTL_SECONDS", "1800"))
SESSION_KEY_PREFIX = "session:"


def _key(session_id):
    return f"{SESSION_KEY_PREFIX}{session_id}"


def create_session(user_id, username, email, ip, user_agent):
    """Creates the session in both stores: Redis is the live, auto-expiring
    cache used on every request; Postgres is the durable audit trail that
    survives Redis evicting the key once the TTL elapses."""
    session_id = str(uuid.uuid4())
    expires_at = datetime.now(timezone.utc) + timedelta(seconds=SESSION_TTL_SECONDS)
    payload = json.dumps({
        "userId": user_id,
        "username": username,
        "email": email,
        "createdAt": int(time.time() * 1000),
    })

    redis_client.set(_key(session_id), payload, ex=SESSION_TTL_SECONDS)

    db.query(
        """INSERT INTO sessions (session_id, userid, expires_at, ip_address, user_agent)
           VALUES (%s, %s, %s, %s, %s)""",
        (session_id, user_id, expires_at, ip, user_agent),
    )

    db.log_event(
        session_id, "created", "app",
        userid=user_id, detail={"ttlSeconds": SESSION_TTL_SECONDS},
    )

    return {"sessionId": session_id, "expiresAt": expires_at.isoformat(), "ttlSeconds": SESSION_TTL_SECONDS}


def get_session(session_id):
    """Reads the session from Redis (source of truth for "is this session
    still alive") and applies a sliding-expiration refresh on access."""
    raw = redis_client.get(_key(session_id))
    if not raw:
        return None

    redis_client.expire(_key(session_id), SESSION_TTL_SECONDS)
    ttl = redis_client.ttl(_key(session_id))

    try:
        db.query(
            "UPDATE sessions SET last_accessed_at = now() WHERE session_id = %s",
            (session_id,),
        )
        db.log_event(session_id, "accessed", "app", detail={"ttlRemaining": ttl})
    except Exception as exc:  # audit logging must never break the request
        print(f"failed to record session access: {exc}")

    data = json.loads(raw)
    data["ttlRemaining"] = ttl
    return data


def destroy_session(session_id, reason="logout"):
    redis_client.delete(_key(session_id))

    db.query(
        """UPDATE sessions SET ended_at = now(), end_reason = %s
           WHERE session_id = %s AND ended_at IS NULL""",
        (reason, session_id),
    )

    db.log_event(session_id, "logged_out", "app", detail={"reason": reason})
