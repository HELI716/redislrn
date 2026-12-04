import os
from functools import wraps

from flask import Flask, request, jsonify, g

from common.rpc import rpc_call, RpcError

app = Flask(__name__)

COOKIE_NAME = "sid"


def call(queue, action, payload=None):
    """rpc_call wrapped so a dead/slow backend service degrades to a clean
    504 instead of the gateway process blowing up or hanging forever."""
    try:
        return rpc_call(queue, action, payload or {}, timeout=10.0)
    except TimeoutError:
        raise RpcError(f"{queue} did not respond in time", status=504)


def require_auth(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        session_id = request.cookies.get(COOKIE_NAME)
        if not session_id:
            return jsonify({"error": "not authenticated"}), 401

        try:
            session = call("auth_queue", "get_session", {"session_id": session_id})
        except RpcError as exc:
            resp = jsonify({"error": str(exc)})
            resp.status_code = exc.status
            if exc.status == 401:
                resp.delete_cookie(COOKIE_NAME)
            return resp

        g.session_id = session_id
        g.user = session
        return fn(*args, **kwargs)

    return wrapper


@app.errorhandler(RpcError)
def handle_rpc_error(exc):
    return jsonify({"error": str(exc)}), exc.status


# ---------------------------------------------------------------- auth ----

@app.post("/api/auth/register")
def register():
    body = request.get_json(silent=True) or {}
    result = call("auth_queue", "register", body)
    return jsonify(result), 201


@app.post("/api/auth/login")
def login():
    body = request.get_json(silent=True) or {}
    session = call("auth_queue", "login", {
        **body,
        "ip": request.remote_addr,
        "user_agent": request.headers.get("User-Agent"),
    })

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


@app.post("/api/auth/logout")
@require_auth
def logout():
    result = call("auth_queue", "logout", {"session_id": g.session_id})
    resp = jsonify(result)
    resp.delete_cookie(COOKIE_NAME)
    return resp


@app.get("/api/auth/me")
@require_auth
def me():
    return jsonify({"user": g.user})


@app.get("/api/sessions/events")
def session_events():
    limit = request.args.get("limit", 50)
    return jsonify(call("auth_queue", "session_events", {"limit": limit}))


# ------------------------------------------------------------- profile ----

@app.get("/api/profile")
@require_auth
def get_profile():
    return jsonify(call("profile_queue", "get_profile", {"user_id": g.user["userId"]}))


@app.put("/api/profile")
@require_auth
def update_profile():
    body = request.get_json(silent=True) or {}
    body["user_id"] = g.user["userId"]
    return jsonify(call("profile_queue", "update_profile", body))


# ------------------------------------------------------------- products ---

@app.get("/api/products")
def list_products():
    return jsonify(call("product_queue", "list_products", {}))


@app.get("/api/products/<int:product_id>")
def get_product(product_id):
    return jsonify(call("product_queue", "get_product", {"product_id": product_id}))


# ------------------------------------------------------------------ cart --

@app.get("/api/cart")
@require_auth
def get_cart():
    return jsonify(call("cart_queue", "get_cart", {"user_id": g.user["userId"]}))


@app.post("/api/cart/items")
@require_auth
def add_cart_item():
    body = request.get_json(silent=True) or {}
    return jsonify(call("cart_queue", "add_item", {
        "user_id": g.user["userId"],
        "product_id": body.get("product_id"),
        "qty": body.get("qty", 1),
    }))


@app.delete("/api/cart/items/<int:product_id>")
@require_auth
def remove_cart_item(product_id):
    return jsonify(call("cart_queue", "remove_item", {
        "user_id": g.user["userId"],
        "product_id": product_id,
    }))


# -------------------------------------------------------------- checkout --

@app.post("/api/checkout")
@require_auth
def checkout():
    user_id = g.user["userId"]
    cart = call("cart_queue", "get_cart", {"user_id": user_id})
    if not cart["items"]:
        raise RpcError("cart is empty", status=400)

    items = []
    for product_id, qty in cart["items"].items():
        product = call("product_queue", "get_product", {"product_id": int(product_id)})
        items.append({
            "product_id": product["id"],
            "product_name": product["name"],
            "qty": qty,
            "price_cents": product["price_cents"],
        })

    order = call("history_queue", "create_order", {"user_id": user_id, "items": items})
    call("cart_queue", "clear_cart", {"user_id": user_id})
    return jsonify(order)


@app.get("/api/orders")
@require_auth
def list_orders():
    return jsonify(call("history_queue", "list_orders", {"user_id": g.user["userId"]}))


# ------------------------------------------------------------------------

@app.get("/healthz")
def healthz():
    return jsonify({"status": "ok"})


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8080"))
    app.run(host="0.0.0.0", port=port)
