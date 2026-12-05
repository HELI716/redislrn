import os

from redis_client import redis_client
from common.rpc import RpcServer, RpcError
from common.events import publish

CART_TTL_SECONDS = int(os.environ.get("CART_TTL_SECONDS", "604800"))  # 7 days: cart abandonment window


def _key(user_id):
    return f"cart:{user_id}"


def _read_cart(user_id):
    raw = redis_client.hgetall(_key(user_id))
    items = {product_id: int(qty) for product_id, qty in raw.items()}
    ttl = redis_client.ttl(_key(user_id))
    return {"items": items, "ttlRemaining": ttl if ttl and ttl > 0 else None}


def handle_get_cart(payload):
    user_id = payload.get("user_id")
    if not user_id:
        raise RpcError("user_id is required", status=400)
    return _read_cart(user_id)


def handle_add_item(payload):
    user_id = payload.get("user_id")
    product_id = payload.get("product_id")
    qty = int(payload.get("qty", 1))
    if not user_id or not product_id:
        raise RpcError("user_id and product_id are required", status=400)
    if qty < 1:
        raise RpcError("qty must be at least 1", status=400)

    key = _key(user_id)
    redis_client.hincrby(key, str(product_id), qty)
    redis_client.expire(key, CART_TTL_SECONDS)
    publish("cart_item_added", "cart", user_id=user_id, product_id=product_id, qty=qty)
    return _read_cart(user_id)


def handle_remove_item(payload):
    user_id = payload.get("user_id")
    product_id = payload.get("product_id")
    if not user_id or not product_id:
        raise RpcError("user_id and product_id are required", status=400)

    key = _key(user_id)
    redis_client.hdel(key, str(product_id))
    publish("cart_item_removed", "cart", user_id=user_id, product_id=product_id)
    return _read_cart(user_id)


def handle_clear_cart(payload):
    user_id = payload.get("user_id")
    if not user_id:
        raise RpcError("user_id is required", status=400)
    redis_client.delete(_key(user_id))
    publish("cart_cleared", "cart", user_id=user_id)
    return {"items": {}, "ttlRemaining": None}


if __name__ == "__main__":
    RpcServer("cart_queue", {
        "get_cart": handle_get_cart,
        "add_item": handle_add_item,
        "remove_item": handle_remove_item,
        "clear_cart": handle_clear_cart,
    }).start()
