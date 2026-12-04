import db
from common.rpc import RpcServer, RpcError


def handle_list_products(payload):
    products = db.query(
        "SELECT id, name, description, price_cents, stock, created_at FROM products ORDER BY id",
        fetch=True,
    )
    return {"products": products}


def handle_get_product(payload):
    product_id = payload.get("product_id")
    if not product_id:
        raise RpcError("product_id is required", status=400)

    product = db.query_one(
        "SELECT id, name, description, price_cents, stock, created_at FROM products WHERE id = %s",
        (product_id,),
    )
    if not product:
        raise RpcError(f"product {product_id} not found", status=404)
    return product


if __name__ == "__main__":
    RpcServer("product_queue", {
        "list_products": handle_list_products,
        "get_product": handle_get_product,
    }).start()
