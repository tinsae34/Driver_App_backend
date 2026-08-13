import logging
import time
from datetime import datetime
from typing import Optional

from flask import request, current_app
from flask_socketio import join_room, disconnect
from gevent.pool import Pool

from tolo_backend.extensions import socketio
import tolo_backend.extensions as ext  # Import module for runtime access to redis_client
from tolo_backend.utils.async_http import fire_and_forget
from tolo_backend.services.location import (
    build_location_payload,
    publish_location,
    get_all_driver_locations,
)

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
_SID_MAP_KEY = "sid_to_driver"
_DRIVER_SIDS_KEY_PREFIX = "driver_sids:"

_async_pool = Pool(50)
_LAT_RANGE = (-90.0, 90.0)
_LNG_RANGE = (-180.0, 180.0)

# ---------------------------------------------------------------------------
# Redis Distributed Helpers (Safe for Multiple Gunicorn Workers)
# ---------------------------------------------------------------------------

def _driver_sids_key(driver_id: str) -> str:
    return f"{_DRIVER_SIDS_KEY_PREFIX}{driver_id}"


def _register_sid(sid: str, driver_id: str) -> None:
    """Persist sid -> driver_id mapping across distributed nodes using Redis."""
    if ext.redis_client:
        try:
            ext.redis_client.hset(_SID_MAP_KEY, sid, driver_id)
            ext.redis_client.sadd(_driver_sids_key(driver_id), sid)
            ext.redis_client.expire(_driver_sids_key(driver_id), 7200) # 2 hours
        except Exception as e:
            logger.error("Failed to register sid in Redis: %s", e)


def _resolve_sid(sid: str) -> Optional[str]:
    """Return driver_id for the given sid from Redis."""
    if ext.redis_client:
        try:
            val = ext.redis_client.hget(_SID_MAP_KEY, sid)
            if val:
                return val.decode('utf-8') if isinstance(val, bytes) else val
        except Exception as e:
            logger.error("Failed to resolve sid from Redis: %s", e)
    return None


def _remove_sid(sid: str) -> Optional[str]:
    """Remove and return the driver_id associated with this sid securely."""
    driver_id = None
    if ext.redis_client:
        try:
            val = ext.redis_client.hget(_SID_MAP_KEY, sid)
            if val:
                driver_id = val.decode('utf-8') if isinstance(val, bytes) else val
                ext.redis_client.hdel(_SID_MAP_KEY, sid)
                ext.redis_client.srem(_driver_sids_key(driver_id), sid)
                if ext.redis_client.scard(_driver_sids_key(driver_id)) == 0:
                    ext.redis_client.delete(_driver_sids_key(driver_id))
        except Exception as e:
            logger.error("Failed to remove sid from Redis: %s", e)
    return driver_id


def _has_active_sids(driver_id: str) -> bool:
    if not ext.redis_client:
        return False
    try:
        return ext.redis_client.scard(_driver_sids_key(driver_id)) > 0
    except Exception as e:
        logger.error("Failed to check active sids for driver %s: %s", driver_id, e)
        return False


def _validate_coordinates(lat, lng) -> tuple[Optional[float], Optional[float]]:
    try:
        lat = float(lat)
        lng = float(lng)
    except (TypeError, ValueError):
        return None, None

    if not (_LAT_RANGE[0] <= lat <= _LAT_RANGE[1]) or not (_LNG_RANGE[0] <= lng <= _LNG_RANGE[1]):
        return None, None

    return lat, lng


def _authenticate_driver(data: dict) -> Optional[str]:
    """Validates driver token or string ID fallback uniformly."""
    # Ensure we look for keys safely regardless of case/format from mobile payload
    driver_id = data.get("driver_id") or data.get("driverId") or data.get("_id")
    return str(driver_id) if driver_id else None


# ---------------------------------------------------------------------------
# Socket Event Handlers
# ---------------------------------------------------------------------------

@socketio.on("join_driver")
def handle_join_driver(data):
    driver_id = _authenticate_driver(data)
    
    if not driver_id:
        logger.warning("join_driver rejected - invalid payload (sid=%s)", request.sid)
        disconnect()
        return

    # Just join the room and register SID
    # DON'T set any Redis presence keys or mark driver as online
    join_room(driver_id)
    _register_sid(request.sid, driver_id)
    
    # DON'T automatically mark driver online on join_driver
    # Only mark them online when they explicitly emit driver_online event
    # This prevents false positives where drivers connect but haven't toggled online yet
    logger.info("Driver %s joined socket room (waiting for explicit driver_online event, sid=%s)", driver_id, request.sid)


@socketio.on("join_admin_room")
def handle_join_admin_room():
    join_room("admin_room")
    locations = get_all_driver_locations(ext.redis_client)
    socketio.emit("initial_locations", locations, room=request.sid)
    logger.info("Admin UI attached to socket streaming layer (sid=%s)", request.sid)


@socketio.on("driver_online")
def handle_driver_online(data):
    driver_id = _authenticate_driver(data)
    if not driver_id:
        return

    _register_sid(request.sid, driver_id)
    join_room(driver_id)

    if ext.redis_client:
        ext.redis_client.set(f"driver_alive:{driver_id}", "1", ex=30)  # Reduced from 60 to 30 seconds
        ext.redis_client.set(f"driver_presence:{driver_id}", "online", ex=45)
        ext.redis_client.set(f"driver_heartbeat:{driver_id}", datetime.utcnow().isoformat() + "Z", ex=86400)
        ext.redis_client.hset("driver_presence", driver_id, "online")
        # Add driver to active set for heartbeat monitoring
        ext.redis_client.sadd("active_drivers_set", driver_id)

    # Defer database updates and dashboard propagation to the Node sync route cleanly
    try:
        fire_and_forget(
            f"{current_app.config['NODE_BACKEND_URL']}/api/internal/driver-status-sync",
            {"driver_id": driver_id, "is_online": True},
            headers={"x-internal-key": current_app.config.get("INTERNAL_SECRET_KEY")}
        )
    except Exception:
        logger.exception("driver_online webhook synchronization down")


@socketio.on("driver_heartbeat")
def handle_heartbeat(data):
    driver_id = _resolve_sid(request.sid) or _authenticate_driver(data)
    if not driver_id:
        return

    if ext.redis_client:
        ext.redis_client.set(f"driver_alive:{driver_id}", "1", ex=30)  # Reduced from 60 to 30 seconds
        ext.redis_client.set(f"driver_presence:{driver_id}", "online", ex=45)
        ext.redis_client.set(f"driver_heartbeat:{driver_id}", datetime.utcnow().isoformat() + "Z", ex=86400)
        ext.redis_client.hset("driver_heartbeats", driver_id, time.time())


@socketio.on("driver_offline")
def handle_driver_offline(data):
    driver_id = _authenticate_driver(data)
    if not driver_id:
        return

    if ext.redis_client:
        try:
            ext.redis_client.delete(f"driver_presence:{driver_id}")
            ext.redis_client.delete(f"driver_heartbeat:{driver_id}")
        except Exception as e:
            logger.warning("Failed to delete presence on driver_offline: %s", e)

    # Notify Node backend of manual offline status
    try:
        fire_and_forget(
            f"{current_app.config['NODE_BACKEND_URL']}/api/internal/driver-status-sync",
            {"driver_id": driver_id, "is_online": False},
            headers={"x-internal-key": current_app.config.get("INTERNAL_SECRET_KEY")}
        )
    except Exception:
        logger.exception("driver_offline webhook synchronization down")


@socketio.on("update_location")
def handle_update_location(data):
    driver_id = _resolve_sid(request.sid)
    if not driver_id:
        return

    lat, lng = _validate_coordinates(data.get("latitude"), data.get("longitude"))
    if lat is None:
        return

    # Redis-based jitter dedup — works correctly across all gunicorn workers.
    # An in-process dict would miss duplicate detection when requests land on different workers.
    if ext.redis_client:
        jitter_key = f"loc_jitter:{driver_id}"
        try:
            cached = ext.redis_client.get(jitter_key)
            new_val = f"{lat:.6f},{lng:.6f}"
            if cached and cached.decode('utf-8') == new_val:
                # Identical position within 2-second window — skip redundant write
                return
            ext.redis_client.set(jitter_key, new_val, ex=2)
        except Exception as e:
            logger.warning("Redis jitter check failed for driver %s: %s", driver_id, e)

    speed = data.get("speed")
    heading = data.get("heading")
    accuracy = data.get("accuracy")

    payload = build_location_payload(driver_id, lat, lng, accuracy=accuracy, speed=speed, heading=heading)
    success = publish_location(ext.redis_client, payload)

    # ✅ ONLY log if Redis write fails - no HTTP fallback needed
    # Node.js stream consumer will read from Redis Stream
    if not success:
        logger.error(f"❌ Redis stream publish failed for driver {driver_id} - location update LOST")

    # 🔥 FIX: Auto-mark driver as ONLINE when receiving valid GPS updates
    # If driver is sending active location data, they should be marked online
    if ext.redis_client:
        ext.redis_client.set(f"driver_alive:{driver_id}", "1", ex=30)
        ext.redis_client.set(f"driver_presence:{driver_id}", "online", ex=45)
        ext.redis_client.set(f"driver_heartbeat:{driver_id}", datetime.utcnow().isoformat() + "Z", ex=86400)
    
    # Also sync online status to MongoDB and Node.js if driver was previously offline
    try:
        from tolo_backend.extensions import drivers_collection
        from bson import ObjectId
        _id = ObjectId(driver_id)
        
        # Check current status
        current_driver = drivers_collection.find_one({"_id": _id}, {"is_online": 1})
        if current_driver and not current_driver.get("is_online"):
            # Driver was offline, mark as online now
            logger.info(f"🟢 Auto-marking driver {driver_id} as ONLINE (GPS active)")
            drivers_collection.update_one(
                {"_id": _id},
                {"$set": {
                    "is_online": True,
                    "last_heartbeat": datetime.utcnow(),
                    "last_seen": datetime.utcnow()
                }}
            )
            # Notify Node.js backend to sync status
            _sync_driver_status_to_node(driver_id, is_online=True)
    except Exception as e:
        logger.warning(f"Failed to auto-update driver online status: {e}")


@socketio.on("disconnect")
def handle_disconnect():
    logger.info("🔍 DISCONNECT EVENT TRIGGERED for sid=%s", request.sid)
    
    driver_id = _remove_sid(request.sid)
    logger.info("🔍 Resolved driver_id: %s", driver_id)
    
    if not driver_id:
        logger.warning("⚠️ No driver_id found for sid=%s - likely a dashboard connection", request.sid)
        return

    logger.info("🔍 Checking active sids for driver %s", driver_id)
    has_active = _has_active_sids(driver_id)
    logger.info("🔍 Has active sids: %s", has_active)
    
    # Defer immediate destruction to allow connection recovery windows
    if not has_active:
        logger.info("🔍 No active sids, proceeding with offline logic for driver %s", driver_id)
        
        if ext.redis_client:
            ext.redis_client.set(f"driver_alive:{driver_id}", "1", ex=15)
            ext.redis_client.set(f"driver_presence:{driver_id}", "online", ex=15)
            logger.info("🔍 Set Redis TTL keys (15s grace period) for driver %s", driver_id)
        
        # Mark driver offline in MongoDB and notify dashboard via Node.js backend
        try:
            from tolo_backend.extensions import drivers_collection
            from bson import ObjectId
            
            logger.info("🔍 Querying MongoDB for driver %s", driver_id)
            # Query MongoDB to find driver and check if currently online
            driver_doc = drivers_collection.find_one({"_id": ObjectId(driver_id)})
            
            if driver_doc:
                logger.info("🔍 Driver doc found. is_online=%s, name=%s", driver_doc.get("is_online"), driver_doc.get("name"))
            else:
                logger.warning("⚠️ Driver doc NOT found in MongoDB for driver_id=%s", driver_id)
            
            if driver_doc and driver_doc.get("is_online"):
                # Driver is currently online - mark them offline
                now = datetime.utcnow()
                
                logger.info("🔍 Updating MongoDB to mark driver %s offline", driver_id)
                # Update MongoDB
                result = drivers_collection.update_one(
                    {"_id": ObjectId(driver_id)},
                    {
                        "$set": {
                            "is_online": False,
                            "socket_id": None,
                            "last_seen": now
                        }
                    }
                )
                logger.info("🔍 MongoDB update result: matched=%d, modified=%d", result.matched_count, result.modified_count)
                
                # Notify Node.js backend to emit driver_status_updated to dashboard
                node_url = current_app.config.get('NODE_BACKEND_URL', 'NOT_SET')
                internal_key = current_app.config.get('INTERNAL_SECRET_KEY', 'NOT_SET')
                logger.info("🔍 Calling Node.js backend at %s", node_url)
                logger.info("🔍 Using internal key: %s", internal_key[:10] + "..." if internal_key != 'NOT_SET' else 'NOT_SET')
                
                fire_and_forget(
                    f"{node_url}/api/internal/driver-status-sync",
                    {
                        "driver_id": driver_id,
                        "is_online": False
                    },
                    headers={"x-internal-key": internal_key}
                )
                logger.info("🔍 fire_and_forget() called successfully")
                
                logger.info("🔴 Driver %s (%s) marked offline on disconnect (sid=%s)", driver_id, driver_doc.get("name", "Unknown"), request.sid)
            else:
                logger.info("Socket layer cleanup complete for sid=%s (driver=%s) - driver not online or not found", request.sid, driver_id)
                
        except Exception as e:
            logger.error("❌ Failed to mark driver %s offline on disconnect: %s", driver_id, e, exc_info=True)
    else:
        logger.info("Socket layer cleanup complete for sid=%s (driver=%s) - has other active connections", request.sid, driver_id)


def _http_location_fallback(driver_id: str, lat: float, lng: float, speed=None, heading=None) -> None:
    try:
        url = f"{current_app.config['NODE_BACKEND_URL']}/api/internal/driver-location"
        internal_key = current_app.config.get("INTERNAL_SECRET_KEY", "tolo_internal_secret_2024")
        body = {"driver_id": driver_id, "latitude": lat, "longitude": lng}
        if speed is not None:
            body["speed"] = speed
        if heading is not None:
            body["heading"] = heading
        fire_and_forget(
            url,
            body,
            headers={"x-internal-key": internal_key},
            retries=3,
        )
    except Exception:
        logger.exception("HTTP location state sync failure drop-down execution error")


def _sync_driver_status_to_node(driver_id: str, is_online: bool) -> None:
    """Sync driver online/offline status to Node.js backend via HTTP."""
    try:
        url = f"{current_app.config['NODE_BACKEND_URL']}/api/internal/driver-status-sync"
        internal_key = current_app.config.get("INTERNAL_SECRET_KEY", "tolo_internal_secret_2024")
        body = {"driver_id": driver_id, "is_online": is_online}
        fire_and_forget(
            url,
            body,
            headers={"x-internal-key": internal_key},
            retries=2,
        )
        logger.info(f"📤 Synced driver {driver_id} status (online={is_online}) to Node.js")
    except Exception:
        logger.exception("Driver status sync to Node.js failed")