import bcrypt
import psycopg2

import db
import session_service
from common.rpc import RpcServer, RpcError
from common.events import publish

SALT_ROUNDS = 10


def handle_register(payload):
    username = payload.get("username")
    email = payload.get("email")
    password = payload.get("password")
    if not username or not email or not password:
        raise RpcError("username, email and password are required", status=400)

    password_hash = bcrypt.hashpw(password.encode("utf-8"), bcrypt.gensalt(SALT_ROUNDS)).decode("utf-8")
    try:
        user = db.query_one(
            """INSERT INTO users (username, email, password_hash)
               VALUES (%s, %s, %s)
               RETURNING userid, username, email, created_at""",
            (username, email, password_hash),
        )
    except psycopg2.errors.UniqueViolation:
        raise RpcError("username or email already taken", status=409)

    publish("user_registered", "auth", user_id=user["userid"], username=username, email=email)
    return {"user": user}


def handle_login(payload):
    email = payload.get("email")
    password = payload.get("password")
    if not email or not password:
        raise RpcError("email and password are required", status=400)

    user = db.query_one(
        "SELECT userid, username, email, password_hash FROM users WHERE email = %s",
        (email,),
    )
    if not user or not bcrypt.checkpw(password.encode("utf-8"), user["password_hash"].encode("utf-8")):
        raise RpcError("invalid credentials", status=401)

    session = session_service.create_session(
        user_id=user["userid"],
        username=user["username"],
        email=user["email"],
        ip=payload.get("ip"),
        user_agent=payload.get("user_agent"),
    )
    publish("user_logged_in", "auth", user_id=user["userid"], username=user["username"], ip=payload.get("ip"))
    return session


def handle_get_session(payload):
    session_id = payload.get("session_id")
    if not session_id:
        raise RpcError("session_id is required", status=400)

    session = session_service.get_session(session_id)
    if not session:
        raise RpcError("session expired or not found", status=401)
    return session


def handle_logout(payload):
    session_id = payload.get("session_id")
    if not session_id:
        raise RpcError("session_id is required", status=400)

    session = session_service.get_session(session_id)
    session_service.destroy_session(session_id, reason="logout")
    publish("user_logged_out", "auth", user_id=session.get("userId") if session else None)
    return {"message": "logged out"}


def handle_session_events(payload):
    """Learning aid: the audit trail this service + the monitor process
    have been writing, so you can see where each event originated."""
    limit = min(int(payload.get("limit", 50)), 200)
    events = db.query(
        """SELECT id, session_id, userid, event_type, origin, detail, occurred_at
           FROM session_events
           ORDER BY occurred_at DESC
           LIMIT %s""",
        (limit,),
        fetch=True,
    )
    return {"events": events}


if __name__ == "__main__":
    RpcServer("auth_queue", {
        "register": handle_register,
        "login": handle_login,
        "get_session": handle_get_session,
        "logout": handle_logout,
        "session_events": handle_session_events,
    }).start()
