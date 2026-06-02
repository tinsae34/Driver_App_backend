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
    print(f"🔍 update_status called: driver_id={driver_mongo_id}, is_online={is_online}")
    
    now_utc = datetime.utcnow()
    try:
        driver_oid = ObjectId(driver_mongo_id) if ObjectId.is_valid(driver_mongo_id) else driver_mongo_id
    except Exception as e:
        print(f"❌ update_status: Invalid driver_id format: {e}")
        return False

    current = drivers_collection.find_one({"_id": driver_oid}, {"is_online": 1, "name": 1})
    if not current:
        print(f"❌ update_status: Driver {driver_mongo_id} not found in database")
        return False
    
    driver_name = current.get("name", "Unknown")
    current_status = current.get("is_online", False)
    
    print(f"🔍 update_status: Driver {driver_name} current status: {current_status}, target: {is_online}")
    
    if current_status == is_online:
        print(f"⚠️ update_status: Driver {driver_name} already {('online' if is_online else 'offline')}, skipping")
        return False  # Status matches target state, abandon write pipeline

    if is_online:
        print(f"🟢 update_status: Marking driver {driver_name} ONLINE")
        drivers_collection.update_one(
            {"_id": driver_oid},
            {"$set": {"is_online": True, "last_seen": now_utc, "last_heartbeat": now_utc}}
        )
        if redis_client:
            redis_client.set(f"driver_alive:{str(driver_mongo_id)}", "1", ex=30)  # Changed from 60 to 30 to match other handlers
            redis_client.set(f"driver_presence:{str(driver_mongo_id)}", "online", ex=45)
            redis_client.set(f"driver_heartbeat:{str(driver_mongo_id)}", now_utc.isoformat() + "Z", ex=86400)
    else:
        print(f"🔴 update_status: Marking driver {driver_name} OFFLINE")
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
        node_url = current_app.config['NODE_BACKEND_URL']
        internal_key = current_app.config.get("INTERNAL_SECRET_KEY")
        print(f"🚀 update_status: Calling Node.js backend at {node_url}")
        print(f"🚀 update_status: Payload: driver_id={driver_mongo_id}, is_online={is_online}")
        
        fire_and_forget(
            f"{node_url}/api/internal/driver-status-sync",
            {"driver_id": str(driver_mongo_id), "is_online": is_online},
            headers={"x-internal-key": internal_key}
        )
        print(f"✅ update_status: fire_and_forget called successfully")
    except Exception as e:
        print(f"❌ update_status: fire_and_forget failed: {e}")

    return True


# ---------------------------------------------------------------------------
# Background Process: Redis Key Expiration Watchdog Loop
# ---------------------------------------------------------------------------

def monitor_heartbeats(app, r_client, sock_io):
    """
    Heartbeat monitor that checks for expired driver_alive keys.
    Runs every 15 seconds and marks drivers offline if their heartbeat expired.
    """
    print("✅ Optimized Heartbeat Watchdog running")
    print(f"🔍 Heartbeat: Checking driver_alive keys with 30s TTL")
    print(f"🔍 Heartbeat: Will check every 15 seconds")
    
    iteration = 0
    while True:
        try:
            iteration += 1
            if r_client:
                # Get all drivers in the active set
                online_driver_ids = r_client.smembers("active_drivers_set")
                
                # Always log, even if empty
                print(f"🔍 Heartbeat iteration {iteration}: Found {len(online_driver_ids)} drivers in active_drivers_set")
                
                if online_driver_ids:
                    print(f"🔍 Heartbeat: Active drivers: {[d.decode('utf-8') if isinstance(d, bytes) else d for d in online_driver_ids]}")
                
                for driver_id_bytes in online_driver_ids:
                    driver_id = driver_id_bytes.decode('utf-8') if isinstance(driver_id_bytes, bytes) else driver_id_bytes
                    
                    # Check if driver_alive key exists
                    alive_key = f"driver_alive:{driver_id}"
                    exists = r_client.exists(alive_key)
                    
                    print(f"🔍 Heartbeat: Checking driver {driver_id}, alive_key exists: {exists}")
                    
                    if not exists:
                        # Driver heartbeat expired - mark offline
                        print(f"🔴 Heartbeat: Driver {driver_id} expired (driver_alive key missing)")
                        
                        # Remove from active set
                        r_client.srem("active_drivers_set", driver_id)
                        
                        # Mark driver offline
                        with app.app_context():
                            success = update_status(driver_id, False)
                            if success:
                                print(f"✅ Heartbeat: Driver {driver_id} marked offline successfully")
                            else:
                                print(f"⚠️ Heartbeat: Driver {driver_id} was already offline")
                    else:
                        # Driver is still alive - check TTL for debugging
                        ttl = r_client.ttl(alive_key)
                        print(f"⏰ Heartbeat: Driver {driver_id} is alive, TTL: {ttl}s")
            else:
                print(f"❌ Heartbeat iteration {iteration}: Redis client is None!")
        except Exception as e:
            print(f"❌ Heartbeat monitor error: {e}")
            import traceback
            traceback.print_exc()
        
        gevent.sleep(15)