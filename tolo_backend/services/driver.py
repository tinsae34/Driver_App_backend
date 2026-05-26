from bson.objectid import ObjectId
from tolo_backend.extensions import drivers_collection, ordersCol
from tolo_backend.utils.time import get_forced_local_time
from tolo_backend.services.fcm import save_driver_fcm_token
from tolo_backend.utils.async_http import fire_and_forget
from flask import current_app
from datetime import datetime, timedelta
import gevent
import time
from tolo_backend.services.location import mark_driver_offline

def login_driver(driver_id, fcm_token):
    driver = drivers_collection.find_one({"id": driver_id})
    if not driver:
        return None
    
    if fcm_token:
        save_driver_fcm_token({"id": driver_id}, fcm_token)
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

def update_availability(driver_mongo_id, is_available):
    drivers_collection.update_one(
        {"_id": ObjectId(driver_mongo_id)},
        {"$set": {
            "is_working_today": is_available,
            "last_availability_update": datetime.now()
        }}
    )
    
    # Sync with Node dashboard
    url = f"{current_app.config['NODE_BACKEND_URL']}/api/internal/sync-availability"
    payload = {"driver_id": driver_mongo_id, "is_available": is_available}
    fire_and_forget(url, payload)

def update_status(driver_mongo_id, is_online):
    """
    DEPRECATED: Status updates now handled by Node.js PresenceManager.
    This function only syncs to Node.js dashboard, does NOT update MongoDB.
    MongoDB updates are handled by PresenceManager via Redis TTL expiration.
    """
    # DO NOT update MongoDB here - PresenceManager owns driver status
    # Only notify Node.js dashboard to trigger PresenceManager
    
    url = f"{current_app.config['NODE_BACKEND_URL']}/api/internal/driver-status-sync"
    payload = {"driver_id": driver_mongo_id, "is_online": is_online}
    fire_and_forget(url, payload)

    # If offline, also sync availability to Node dashboard
    if not is_online:
        url_avail = f"{current_app.config['NODE_BACKEND_URL']}/api/internal/sync-availability"
        fire_and_forget(url_avail, {"driver_id": driver_mongo_id, "is_available": False})

def monitor_heartbeats(app, redis_client, socketio):
    """
    DEPRECATED: Heartbeat monitoring now handled by Node.js PresenceManager.
    
    PresenceManager uses Redis TTL keys with 90-second expiration.
    This Python monitor is disabled to prevent conflicts.
    
    To re-enable (not recommended):
    - Uncomment the code below
    - Ensure TIMEOUT_SECONDS matches PresenceManager's PRESENCE_TTL
    """
    print("⚠️ Python heartbeat monitor is DISABLED - Node.js PresenceManager handles this")
    return
    
    # DISABLED CODE BELOW - DO NOT UNCOMMENT WITHOUT COORDINATING WITH NODE.JS
    """
    # Production-grade Heartbeat timeouts:
    # Android service sends updates every 5 seconds.
    # We poll every 15 seconds, marking drivers offline if they haven't responded for 20 seconds.
    TIMEOUT_SECONDS = 8
    CHECK_INTERVAL = 2

    while True:
        try:
            now_utc = datetime.utcnow()
            threshold = now_utc - timedelta(seconds=TIMEOUT_SECONDS)

            # Retrieve only online drivers who are stale
            stale_drivers = list(drivers_collection.find({
                "is_online": True,
                "last_seen": {"$lt": threshold}
            }))

            if stale_drivers:
                print(f"🕒 [Heartbeat Monitor] Found {len(stale_drivers)} stale online driver(s).")
                for driver in stale_drivers:
                    driver_id_str = str(driver["_id"])
                    driver_name = driver.get("name", "Unknown")
                    print(f"🔴 Driver {driver_id_str} ({driver_name}) heartbeat stale (last seen: {driver.get('last_seen')}). Marking offline.")

                    # 1. Clean up Redis state if redis is active
                    if redis_client:
                        try:
                            redis_client.hdel("driver_heartbeats", driver_id_str)
                            mark_driver_offline(redis_client, driver_id_str)
                        except Exception as re:
                            print(f"⚠️ Redis cleanup failed for stale driver {driver_id_str}: {re}")

                    # 2. Update status in MongoDB and trigger Node.js dashboard sync
                    with app.app_context():
                        update_status(driver_id_str, False)

                    # 3. Notify dashboard room directly via Socket.IO
                    socketio.emit(
                        "driver_status_updated",
                        {
                            "driver_id": driver_id_str,
                            "is_online": False,
                            "last_seen": now_utc.isoformat() + "Z"
                        },
                        room="admin_room"
                    )

        except Exception as e:
            print(f"❌ Database Heartbeat Monitor Worker Error: {e}")

        gevent.sleep(CHECK_INTERVAL)
    """
