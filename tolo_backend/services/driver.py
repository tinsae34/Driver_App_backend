from bson.objectid import ObjectId
from tolo_backend.extensions import drivers_collection, ordersCol
from tolo_backend.utils.time import get_forced_local_time
from tolo_backend.services.fcm import save_driver_fcm_token
from tolo_backend.utils.async_http import fire_and_forget
from flask import current_app
from datetime import datetime
from tolo_backend.services.location import mark_driver_offline

import gevent


# =========================================================
# LOGIN
# =========================================================

def login_driver(driver_id, fcm_token):

    driver = drivers_collection.find_one({
        "id": driver_id
    })

    if not driver:
        return None

    if fcm_token:
        save_driver_fcm_token(
            {"id": driver_id},
            fcm_token
        )

        driver["fcm_token"] = fcm_token

    return driver


# =========================================================
# DRIVER STATS
# =========================================================

def get_stats(driver_mongo_id):

    now_local = get_forced_local_time()

    today_start = now_local.replace(
        hour=0,
        minute=0,
        second=0,
        microsecond=0
    )

    try:
        driver_oid = ObjectId(driver_mongo_id)
        driver_query = {"$in": [driver_mongo_id, driver_oid]}
    except Exception:
        driver_query = driver_mongo_id

    total_deliveries = ordersCol.count_documents({
        "assigned_driver_id": driver_query
    })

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


# =========================================================
# AVAILABILITY
# =========================================================

def update_availability(driver_mongo_id, is_available):

    drivers_collection.update_one(
        {"_id": ObjectId(driver_mongo_id)},
        {
            "$set": {
                "is_working_today": is_available,
                "last_availability_update": datetime.utcnow()
            }
        }
    )

    try:

        fire_and_forget(
            f"{current_app.config['NODE_BACKEND_URL']}/api/internal/sync-availability",
            {
                "driver_id": driver_mongo_id,
                "is_available": is_available
            }
        )

    except Exception as e:

        print(f"⚠️ Availability sync failed: {e}")


# =========================================================
# STATUS UPDATE
# =========================================================

def update_status(driver_mongo_id, is_online, node_backend_url=None):

    now_utc = datetime.utcnow()

    try:
        driver_oid = ObjectId(driver_mongo_id)
    except Exception:
        return False

    # =====================================================
    # ONLINE
    # =====================================================

    if is_online:

        result = drivers_collection.update_one(
            {
                "_id": driver_oid,
                "is_online": False
            },
            {
                "$set": {
                    "is_online": True,
                    "last_seen": now_utc,
                    "last_heartbeat": now_utc
                }
            }
        )

        changed = result.modified_count > 0

        # already online
        if not changed:

            drivers_collection.update_one(
                {"_id": driver_oid},
                {
                    "$set": {
                        "last_seen": now_utc,
                        "last_heartbeat": now_utc
                    }
                }
            )

            return False

    # =====================================================
    # OFFLINE
    # =====================================================

    else:

        result = drivers_collection.update_one(
            {
                "_id": driver_oid,
                "is_online": True
            },
            {
                "$set": {
                    "is_online": False,
                    "is_working_today": False,
                    "last_seen": now_utc
                }
            }
        )

        changed = result.modified_count > 0

        if not changed:
            return False

    # =====================================================
    # NODE DASHBOARD SYNC
    # =====================================================

    try:
        if node_backend_url:
            fire_and_forget(
                f"{current_app.config['NODE_BACKEND_URL']}/api/internal/driver-status-sync",
                {
                    "driver_id": driver_mongo_id,
                    "is_online": is_online
                }
            )

    except Exception as e:

        print(f"⚠️ Driver status sync failed: {e}")

    # =====================================================
    # OFFLINE AVAILABILITY RESET
    # =====================================================

    if not is_online:

        try:

            fire_and_forget(
                f"{current_app.config['NODE_BACKEND_URL']}/api/internal/sync-availability",
                {
                    "driver_id": driver_mongo_id,
                    "is_available": False
                }
            )

        except Exception as e:

            print(f"⚠️ Availability reset failed: {e}")

    return True


# =========================================================
# REDIS HEARTBEAT MONITOR
# =========================================================

from bson.objectid import ObjectId
from tolo_backend.extensions import drivers_collection, ordersCol
from tolo_backend.utils.time import get_forced_local_time
from tolo_backend.services.fcm import save_driver_fcm_token
from tolo_backend.utils.async_http import fire_and_forget
from flask import current_app
from datetime import datetime
from tolo_backend.services.location import mark_driver_offline

import gevent


# =========================================================
# LOGIN
# =========================================================

def login_driver(driver_id, fcm_token):

    driver = drivers_collection.find_one({
        "id": driver_id
    })

    if not driver:
        return None

    if fcm_token:
        save_driver_fcm_token(
            {"id": driver_id},
            fcm_token
        )

        driver["fcm_token"] = fcm_token

    return driver


# =========================================================
# DRIVER STATS
# =========================================================

def get_stats(driver_mongo_id):

    now_local = get_forced_local_time()

    today_start = now_local.replace(
        hour=0,
        minute=0,
        second=0,
        microsecond=0
    )

    try:
        driver_oid = ObjectId(driver_mongo_id)
        driver_query = {"$in": [driver_mongo_id, driver_oid]}
    except Exception:
        driver_query = driver_mongo_id

    total_deliveries = ordersCol.count_documents({
        "assigned_driver_id": driver_query
    })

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


# =========================================================
# AVAILABILITY
# =========================================================

def update_availability(driver_mongo_id, is_available):

    drivers_collection.update_one(
        {"_id": ObjectId(driver_mongo_id)},
        {
            "$set": {
                "is_working_today": is_available,
                "last_availability_update": datetime.utcnow()
            }
        }
    )

    try:

        fire_and_forget(
            f"{current_app.config['NODE_BACKEND_URL']}/api/internal/sync-availability",
            {
                "driver_id": driver_mongo_id,
                "is_available": is_available
            }
        )

    except Exception as e:

        print(f"⚠️ Availability sync failed: {e}")


# =========================================================
# STATUS UPDATE
# =========================================================

def update_status(driver_mongo_id, is_online, node_backend_url=None):

    now_utc = datetime.utcnow()

    try:
        driver_oid = ObjectId(driver_mongo_id)
    except Exception:
        return False

    # find current state first (IMPORTANT FIX)
    current = drivers_collection.find_one({"_id": driver_oid}, {"is_online": 1})
    if current and current.get("is_online") == is_online:
        # no change → do nothing (prevents ping-pong)
        return False

    if is_online:

        drivers_collection.update_one(
            {"_id": driver_oid},
            {
                "$set": {
                    "is_online": True,
                    "last_seen": now_utc,
                    "last_heartbeat": now_utc
                }
            }
        )

    else:

        drivers_collection.update_one(
            {"_id": driver_oid},
            {
                "$set": {
                    "is_online": False,
                    "is_working_today": False,
                    "last_seen": now_utc
                }
            }
        )

    # safe async sync to Node (only on real change)
    try:
        if node_backend_url:
            fire_and_forget(
                f"{current_app.config['NODE_BACKEND_URL']}/api/internal/driver-status-sync",
                {
                    "driver_id": driver_mongo_id,
                    "is_online": is_online
                }
            )
    except Exception as e:
        print(f"⚠️ Driver status sync failed: {e}")

    # offline cleanup only once
    if not is_online:
        try:
            fire_and_forget(
                f"{current_app.config['NODE_BACKEND_URL']}/api/internal/sync-availability",
                {
                    "driver_id": driver_mongo_id,
                    "is_available": False
                }
            )
        except Exception as e:
            print(f"⚠️ Availability reset failed: {e}")

    return True


# =========================================================
# REDIS HEARTBEAT MONITOR
# =========================================================

def monitor_heartbeats(app, redis_client, socketio):

    HEARTBEAT_TTL = 60
    CHECK_INTERVAL = 15
    GRACE_COUNT_LIMIT = 2

    offline_grace_counter = {}

    print("✅ Redis heartbeat monitor started")

    while True:
        try:
            online_drivers = list(
                drivers_collection.find(
                    {"is_online": True},
                    {"_id": 1}
                )
            )

            now = datetime.utcnow()

            for driver in online_drivers:
                driver_id = str(driver["_id"])

                if not redis_client:
                    continue

                key = f"driver_alive:{driver_id}"
                ttl = redis_client.ttl(key)

                # driver still alive
                if ttl and ttl > 0:
                    offline_grace_counter.pop(driver_id, None)
                    continue

                # start / increment grace counter
                offline_grace_counter[driver_id] = offline_grace_counter.get(driver_id, 0) + 1

                if offline_grace_counter[driver_id] < GRACE_COUNT_LIMIT:
                    continue  # still in grace period

                print(f"🔴 DRIVER OFFLINE CONFIRMED: {driver_id}")

                offline_grace_counter.pop(driver_id, None)

                try:
                    mark_driver_offline(redis_client, driver_id)
                except Exception:
                    pass

                with app.app_context():
                    changed = update_status(driver_id, False)

                if changed:
                    socketio.emit(
                        "driver_status_updated",
                        {
                            "driver_id": driver_id,
                            "is_online": False,
                            "last_seen": now.isoformat() + "Z"
                        },
                        room="admin_room"
                    )

        except Exception as e:
            print(f"❌ Heartbeat monitor error: {e}")

        gevent.sleep(CHECK_INTERVAL)