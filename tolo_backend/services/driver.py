from bson.objectid import ObjectId
from tolo_backend.extensions import drivers_collection, ordersCol
from tolo_backend.utils.time import get_forced_local_time
from tolo_backend.services.fcm import save_driver_fcm_token
from tolo_backend.utils.async_http import fire_and_forget
from flask import current_app
from datetime import datetime
import gevent
import time
from tolo_backend.services.location import mark_driver_offline

def _get_node_url():
    """Safely get NODE_BACKEND_URL from app config or environment."""
    try:
        from flask import current_app
        return current_app.config['NODE_BACKEND_URL'].rstrip('/')
    except:
        import os
        url = os.getenv("NODE_BACKEND_URL") or os.getenv("DASHBOARD_BACKEND_URL") or "https://dashboardbackend-production-9969.up.railway.app"
        return url.rstrip('/')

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

    total_deliveries = ordersCol.count_documents({"assigned_driver_id": driver_mongo_id})
    today_deliveries = ordersCol.count_documents({
        "assigned_driver_id": driver_mongo_id,
        "createdAt": {"$gte": today_start},
        "status": {"$in": ["delivered", "successful"]}
    })
    canceled_deliveries = ordersCol.count_documents({
        "assigned_driver_id": driver_mongo_id,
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
    url = f"{_get_node_url()}/api/internal/sync-availability"
    payload = {"driver_id": driver_mongo_id, "is_available": is_available}
    fire_and_forget(url, payload)

def update_status(driver_mongo_id, is_online):
    update_data = {"is_online": is_online}
    if not is_online:
        update_data["is_working_today"] = False

    drivers_collection.update_one(
        {"_id": ObjectId(driver_mongo_id)},
        {"$set": update_data}
    )
    
    # Sync status with Node dashboard
    url = f"{_get_node_url()}/api/internal/driver-status-sync"
    payload = {"driver_id": driver_mongo_id, "is_online": is_online}
    fire_and_forget(url, payload)

    # If offline, also sync availability to Node dashboard
    if not is_online:
        url_avail = f"{_get_node_url()}/api/internal/sync-availability"
        fire_and_forget(url_avail, {"driver_id": driver_mongo_id, "is_available": False})

def monitor_heartbeats(redis_client, socketio):
    while True:
        try:
            if not redis_client:
                gevent.sleep(30)
                continue
                
            heartbeats = redis_client.hgetall("driver_heartbeats")
            now = time.time()
            
            for driver_id, last_seen in heartbeats.items():
                if now - float(last_seen) > 75: # 75sec
                    print(f"⚠️ Driver {driver_id} heartbeat stale. Marking offline.")
                    
                    #Cleanup local/Redis state
                    redis_client.hdel("driver_heartbeats", driver_id)
                    mark_driver_offline(redis_client, driver_id)
                    
                    #Sync to DB & Dashboard
                    #Note: We need the app context for fire_and_forget
                    with socketio.app.app_context():
                        update_status(driver_id, False)
                        
                    # 3. Notify dashboard room directly if using admin_room
                    socketio.emit("driver_status_updated", {"driver_id": driver_id, "is_online": False}, room="admin_room")

        except Exception as e:
            print(f"❌ Heartbeat Monitor Error: {e}")
            
        gevent.sleep(30) # Check every 30 seconds
