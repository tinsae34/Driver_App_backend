import gevent
from datetime import datetime
from bson.objectid import ObjectId
from flask import current_app

from tolo_backend.extensions import drivers_collection, ordersCol, redis_client
from tolo_backend.utils.time import get_forced_local_time
from tolo_backend.services.fcm import save_driver_fcm_token
from tolo_backend.utils.async_http import fire_and_forget
from tolo_backend.services.location import mark_driver_offline

# ---------------------------------------------------------------------------
# Driver Authentication & Profile Lookups
# ---------------------------------------------------------------------------

def login_driver(driver_id, fcm_token):
    # Search across both string id structures safely
    driver = drivers_collection.find_one({
        "$or": [{"id": driver_id}, {"_id": ObjectId(driver_id) if ObjectId.is_valid(driver_id) else None}]
    })

    if not driver:
        return None

    if fcm_token:
        save_driver_fcm_token({"_id": driver["_id"]}, fcm_token)
        driver["fcm_token"] = fcm_token

    return driver


def get_stats(driver_mongo_id):
    now_local = get_forced_local_time()
    today_start = now_local.replace(hour=0, minute=0, second=0, microsecond=0)

    try:
        driver_oid = ObjectId(driver_mongo_id)
        driver_query = {"$in": [driver_mongo_id, driver_oid]}
    except Exception:
        driver_query = driver_mongo_id

    total_deliveries = ordersCol.count_documents({"assigned_driver_id": driver_query})
    
    today_deliveries = ordersCol.count_documents({
        "assigned_driver_id": driver_query,
        "createdAt": {"$gte": today_start},
        "status": {"$in": ["delivered", "successful"]}
    })

    canceled_deliveries = ordersCol.count_documents({
        "assigned_driver_id": driver_query,
        "status": "canceled"
    })

    return {
        "total_deliveries": total_deliveries,
        "today_deliveries": today_deliveries,
        "canceled_deliveries": canceled_deliveries
    }


# ---------------------------------------------------------------------------
# Business Logic & Core State Modifiers
# ---------------------------------------------------------------------------

def update_availability(driver_mongo_id, is_available):
    try:
        query_id = ObjectId(driver_mongo_id) if ObjectId.is_valid(driver_mongo_id) else driver_mongo_id
        drivers_collection.update_one(
            {"_id": query_id},
            {
                "$set": {
                    "is_working_today": is_available,
                    "last_availability_update": datetime.utcnow()
                }
            }
        )
        
        fire_and_forget(
            f"{current_app.config['NODE_BACKEND_URL']}/api/internal/sync-availability",
            {"driver_id": str(driver_mongo_id), "is_available": is_available},
            headers={"x-internal-key": current_app.config.get("INTERNAL_SECRET_KEY")}
        )
    except Exception as e:
        print(f"⚠️ Availability routing sync interrupted: {e}")


def update_status(driver_mongo_id, is_online):
    """
    State modifier with strict conditional update check. 
    Prevents duplicate pipeline modifications.
    """
    now_utc = datetime.utcnow()
    try:
        driver_oid = ObjectId(driver_mongo_id) if ObjectId.is_valid(driver_mongo_id) else driver_mongo_id
    except Exception:
        return False

    current = drivers_collection.find_one({"_id": driver_oid}, {"is_online": 1})
    if current and current.get("is_online") == is_online:
        return False  # Status matches target state, abandon write pipeline

    if is_online:
        drivers_collection.update_one(
            {"_id": driver_oid},
            {"$set": {"is_online": True, "last_seen": now_utc, "last_heartbeat": now_utc}}
        )
        if redis_client:
            redis_client.set(f"driver_alive:{str(driver_mongo_id)}", "1", ex=60)
            redis_client.set(f"driver_presence:{str(driver_mongo_id)}", "online", ex=45)
            redis_client.set(f"driver_heartbeat:{str(driver_mongo_id)}", now_utc.isoformat() + "Z", ex=86400)
    else:
        drivers_collection.update_one(
            {"_id": driver_oid},
            {"$set": {"is_online": False, "is_working_today": False, "last_seen": now_utc}}
        )
        if redis_client:
            try:
                redis_client.delete(f"driver_presence:{str(driver_mongo_id)}")
                redis_client.delete(f"driver_heartbeat:{str(driver_mongo_id)}")
            except Exception as e:
                print(f"⚠️ Failed to delete Redis presence in update_status: {e}")

    # Forward to Node backend which acts as the official pipeline to your dashboard
    try:
        fire_and_forget(
            f"{current_app.config['NODE_BACKEND_URL']}/api/internal/driver-status-sync",
            {"driver_id": str(driver_mongo_id), "is_online": is_online},
            headers={"x-internal-key": current_app.config.get("INTERNAL_SECRET_KEY")}
        )
    except Exception:
        pass

    return True


# ---------------------------------------------------------------------------
# Background Process: Redis Key Expiration Watchdog Loop
# ---------------------------------------------------------------------------

# Change this in event.py
def monitor_heartbeats(app, r_client, sock_io):
    print("✅ Optimized Heartbeat Watchdog running")
    while True:
        if r_client:
            # ONLY check the Redis set of drivers we know are active
            # This is O(1) or O(N) in memory, not a DB hit
            online_driver_ids = r_client.smembers("active_drivers_set")
            
            for driver_id in online_driver_ids:
                if not r_client.exists(f"driver_alive:{driver_id}"):
                    print(f"🔴 Watchdog dropping: {driver_id}")
                    r_client.srem("active_drivers_set", driver_id)
                    # Trigger your status sync
                    with app.app_context():
                        update_status(driver_id, False)
        
        gevent.sleep(15)