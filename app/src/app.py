import os
from functools import wraps

import bcrypt
import psycopg2
from flask import Flask, request, jsonify, g

import db
import session_service

app = Flask(__name__)

COOKIE_NAME = "sid"
SALT_ROUNDS = 10


def require_auth(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        session_id = request.cookies.get(COOKIE_NAME)
        if not session_id:
            return jsonify({"error": "not authenticated"}), 401

        session = session_service.get_session(session_id)
        if not session:
            resp = jsonify({"error": "session expired or not found"})
            resp.status_code = 401
            resp.delete_cookie(COOKIE_NAME)
            return resp

        g.session_id = session_id
        g.user = session
        return fn(*args, **kwargs)

    return wrapper


@app.post("/api/register")
def register():
    body = request.get_json(silent=True) or {}
    username = body.get("username")
    email = body.get("email")
    password = body.get("password")

    if not username or not email or not password:
        return jsonify({"error": "username, email and password are required"}), 400

    password_hash = bcrypt.hashpw(password.encode("utf-8"), bcrypt.gensalt(SALT_ROUNDS)).decode("utf-8")

    try:
        user = db.query_one(
            """INSERT INTO users (username, email, password_hash)
               VALUES (%s, %s, %s)
               RETURNING userid, username, email, created_at""",
            (username, email, password_hash),
        )
        return jsonify({"user": user}), 201
    except psycopg2.errors.UniqueViolation:
        return jsonify({"error": "username or email already taken"}), 409
    except Exception as exc:
        app.logger.error("register error: %s", exc)
        return jsonify({"error": "internal error"}), 500


@app.post("/api/login")
def login():
    body = request.get_json(silent=True) or {}
    email = body.get("email")
    password = body.get("password")

    if not email or not password:
        return jsonify({"error": "email and password are required"}), 400

    user = db.query_one(
        "SELECT userid, username, email, password_hash FROM users WHERE email = %s",
        (email,),
    )
    if not user:
        return jsonify({"error": "invalid credentials"}), 401

    if not bcrypt.checkpw(password.encode("utf-8"), user["password_hash"].encode("utf-8")):
        return jsonify({"error": "invalid credentials"}), 401

    session = session_service.create_session(
        user_id=user["userid"],
        username=user["username"],
        email=user["email"],
        ip=request.remote_addr,
        user_agent=request.headers.get("User-Agent"),
    )

    resp = jsonify({
        "message": "logged in",
        "expiresAt": session["expiresAt"],
        "ttlSeconds": session["ttlSeconds"],
    })
    resp.set_cookie(
        COOKIE_NAME,
        session["sessionId"],
        httponly=True,
        samesite="Lax",
        max_age=session["ttlSeconds"],
        # secure=True,  # enable once served over HTTPS
    )
    return resp


@app.post("/api/logout")
@require_auth
def logout():
    session_service.destroy_session(g.session_id, reason="logout")
    resp = jsonify({"message": "logged out"})
    resp.delete_cookie(COOKIE_NAME)
    return resp


@app.get("/api/me")
@require_auth
def me():
    return jsonify({"user": g.user})


@app.get("/api/sessions/events")
def session_events():
    """Learning aid: inspect the audit trail this app + the monitor process
    have been writing, so you can see where each event originated."""
    limit = min(int(request.args.get("limit", 50)), 200)
    events = db.query(
        """SELECT id, session_id, userid, event_type, origin, detail, occurred_at
           FROM session_events
           ORDER BY occurred_at DESC
           LIMIT %s""",
        (limit,),
        fetch=True,
    )
    return jsonify({"events": events})


@app.get("/healthz")
def healthz():
    return jsonify({"status": "ok"})


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "3000"))
    app.run(host="0.0.0.0", port=port)
