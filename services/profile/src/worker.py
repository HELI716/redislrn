import db
from common.rpc import RpcServer, RpcError


def handle_get_profile(payload):
    user_id = payload.get("user_id")
    if not user_id:
        raise RpcError("user_id is required", status=400)

    profile = db.query_one(
        "SELECT userid, full_name, phone, address, updated_at FROM profiles WHERE userid = %s",
        (user_id,),
    )
    if profile:
        return {"profile": profile}

    return {"profile": {"userid": user_id, "full_name": None, "phone": None, "address": None, "updated_at": None}}


def handle_update_profile(payload):
    user_id = payload.get("user_id")
    if not user_id:
        raise RpcError("user_id is required", status=400)

    profile = db.query_one(
        """INSERT INTO profiles (userid, full_name, phone, address, updated_at)
           VALUES (%s, %s, %s, %s, now())
           ON CONFLICT (userid) DO UPDATE SET
               full_name = EXCLUDED.full_name,
               phone = EXCLUDED.phone,
               address = EXCLUDED.address,
               updated_at = now()
           RETURNING userid, full_name, phone, address, updated_at""",
        (user_id, payload.get("full_name"), payload.get("phone"), payload.get("address")),
    )
    return {"profile": profile}


if __name__ == "__main__":
    RpcServer("profile_queue", {
        "get_profile": handle_get_profile,
        "update_profile": handle_update_profile,
    }).start()
