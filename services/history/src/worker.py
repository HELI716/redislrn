import db
from common.rpc import RpcServer, RpcError
from common.events import publish


def handle_create_order(payload):
    user_id = payload.get("user_id")
    items = payload.get("items") or []
    if not user_id:
        raise RpcError("user_id is required", status=400)
    if not items:
        raise RpcError("cart is empty", status=400)

    total_cents = sum(item["price_cents"] * item["qty"] for item in items)

    with db.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO orders (userid, total_cents) VALUES (%s, %s) RETURNING id, created_at",
                (user_id, total_cents),
            )
            order_id, created_at = cur.fetchone()
            for item in items:
                cur.execute(
                    """INSERT INTO order_items (order_id, product_id, product_name, qty, price_cents)
                       VALUES (%s, %s, %s, %s, %s)""",
                    (order_id, item["product_id"], item["product_name"], item["qty"], item["price_cents"]),
                )

    publish(
        "order_placed", "history",
        user_id=user_id, order_id=order_id, total_cents=total_cents, item_count=len(items),
    )

    return {
        "order": {
            "id": order_id,
            "userid": user_id,
            "total_cents": total_cents,
            "created_at": created_at.isoformat(),
            "items": items,
        }
    }


def handle_list_orders(payload):
    user_id = payload.get("user_id")
    if not user_id:
        raise RpcError("user_id is required", status=400)

    orders = db.query(
        "SELECT id, userid, total_cents, created_at FROM orders WHERE userid = %s ORDER BY created_at DESC",
        (user_id,),
        fetch=True,
    )
    for order in orders:
        order["items"] = db.query(
            "SELECT product_id, product_name, qty, price_cents FROM order_items WHERE order_id = %s",
            (order["id"],),
            fetch=True,
        )
    return {"orders": orders}


if __name__ == "__main__":
    RpcServer("history_queue", {
        "create_order": handle_create_order,
        "list_orders": handle_list_orders,
    }).start()
