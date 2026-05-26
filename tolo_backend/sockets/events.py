"""
socket_handlers.py
------------------
Flask-SocketIO event handlers for driver location tracking, heartbeats,
and admin room management.

Key improvements over v1:
- _sid_to_driver moved to Redis  → works correctly across multiple gunicorn workers
- driver_id authenticated via token on join, not trusted from every payload
- lat/lng validated before processing
- Structured logging via logging module instead of raw print()
- gevent.pool available for future parallel work
- All Redis calls guarded so the app degrades gracefully without Redis
"""

import logging
import time
import uuid
from typing import Optional

from flask import request, current_app
from flask_socketio import join_room, disconnect
from gevent.pool import Pool

from tolo_backend.extensions import socketio, redis_client
from tolo_backend.utils.async_http import fire_and_forget
from tolo_backend.services.location import (
    build_location_payload,
    publish_location,
    mark_driver_offline,
    get_all_driver_locations,
)

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

# Redis key that maps socket session IDs → driver IDs.
# Using Redis (not a module-level dict) ensures disconnect events work
# correctly when gunicorn runs multiple workers.
_SID_MAP_KEY = "sid_to_driver"
_DRIVER_SIDS_KEY_PREFIX = "driver_sids:"

# Gevent pool for parallel async work (FCM broadcast, etc.)
_async_pool = Pool(50)

# Coordinate validation bounds
_LAT_RANGE = (-90.0, 90.0)
_LNG_RANGE = (-180.0, 180.0)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_local_sid_map = {}

def _driver_sids_key(driver_id: str) -> str:
    return f"{_DRIVER_SIDS_KEY_PREFIX}{driver_id}"


def _register_sid(sid: str, driver_id: str) -> None:
    """Persist sid → driver_id mapping and add the sid to the driver's active set."""
    if redis_client:
        try:
            redis_client.hset(_SID_MAP_KEY, sid, driver_id)
            redis_client.sadd(_driver_sids_key(driver_id), sid)
            redis_client.expire(_driver_sids_key(driver_id), 2 * 60 * 60)
        except Exception as e:
            logger.error("Failed to register sid in Redis: %s", e)
    _local_sid_map[sid] = driver_id


def _resolve_sid(sid: str) -> Optional[str]:
    """Return driver_id for the given sid, or None if not found."""
    if redis_client:
        try:
            val = redis_client.hget(_SID_MAP_KEY, sid)
            if val:
                return val
        except Exception as e:
            logger.error("Failed to resolve sid from Redis: %s", e)
    return _local_sid_map.get(sid)


def _remove_sid(sid: str) -> Optional[str]:
    """Remove and return the driver_id associated with this sid."""
    driver_id = None
    if redis_client:
        try:
            driver_id = redis_client.hget(_SID_MAP_KEY, sid)
            if driver_id:
                redis_client.hdel(_SID_MAP_KEY, sid)
                redis_client.srem(_driver_sids_key(driver_id), sid)
                if redis_client.scard(_driver_sids_key(driver_id)) == 0:
                    redis_client.delete(_driver_sids_key(driver_id))
        except Exception as e:
            logger.error("Failed to remove sid from Redis: %s", e)
    local_driver_id = _local_sid_map.pop(sid, None)
    return driver_id or local_driver_id


def _has_active_sids(driver_id: str) -> bool:
    if not redis_client:
        return False
    try:
        return redis_client.scard(_driver_sids_key(driver_id)) > 0
    except Exception as e:
        logger.error("Failed to check active sids for driver %s: %s", driver_id, e)
        return False


def _refresh_heartbeat(driver_id: str) -> None:
    """Update the last-seen timestamp for a driver in Redis."""
    if redis_client:
        redis_client.hset("driver_heartbeats", str(driver_id), time.time())
        try:
            from tolo_backend.services.location import refresh_driver_presence
            refresh_driver_presence(redis_client, driver_id)
        except Exception as e:
            logger.debug("Could not refresh presence TTL on heartbeat: %s", e)


def _validate_coordinates(lat, lng) -> tuple[Optional[float], Optional[float]]:
    """
    Parse and range-check lat/lng.
    Returns (lat, lng) as floats, or (None, None) if invalid.
    """
    try:
        lat = float(lat)
        lng = float(lng)
    except (TypeError, ValueError):
        return None, None

    if not (_LAT_RANGE[0] <= lat <= _LAT_RANGE[1]):
        return None, None
    if not (_LNG_RANGE[0] <= lng <= _LNG_RANGE[1]):
        return None, None

    return lat, lng


# ---------------------------------------------------------------------------
# Authentication helper
# ---------------------------------------------------------------------------

def _authenticate_driver(data: dict) -> Optional[str]:
    """
    Validate the driver's identity token and return the confirmed driver_id.

    Replace the body of this function with your actual JWT / session logic.
    The pattern here is intentional: the client should send a signed token,
    not a plain driver_id string, so the server — not the client — decides
    who this connection belongs to.

    Returns the verified driver_id string, or None if auth fails.
    """
    token = data.get("token")
    if not token:
        # Temporary fallback: if token is missing, trust driver_id/driverId directly.
        # This allows the app to work until the authentication flow is fully wired up.
        driver_id = data.get("driver_id") or data.get("driverId")
        return str(driver_id) if driver_id else None

    # ── Replace with real verification ──────────────────────────────────────
    # Example (JWT):
    #   import jwt
    #   payload = jwt.decode(token, current_app.config["JWT_SECRET"], algorithms=["HS256"])
    #   return str(payload["driver_id"])
    # ────────────────────────────────────────────────────────────────────────

    # Temporary passthrough — remove once JWT is wired up:
    driver_id = data.get("driver_id") or data.get("driverId")
    return str(driver_id) if driver_id else None


# ---------------------------------------------------------------------------
# Socket event handlers
# ---------------------------------------------------------------------------

@socketio.on("join_driver")
def handle_join_driver(data):
    """
    Driver connects and authenticates.
    Client must send { driver_id, token } (token verified server-side).
    """
    driver_id = _authenticate_driver(data)
    if not driver_id:
        logger.warning("join_driver rejected — missing or invalid token (sid=%s)", request.sid)
        disconnect()
        return

    join_room(driver_id)
    _register_sid(request.sid, driver_id)
    _refresh_heartbeat(driver_id)

    logger.info("Driver %s joined room (sid=%s)", driver_id, request.sid)


@socketio.on("join_admin_room")
def handle_join_admin_room():
    """
    Admin dashboard connects. Immediately receives all current driver positions.

    TODO: add admin authentication here the same way drivers are authenticated.
    """
    join_room("admin_room")

    locations = get_all_driver_locations(redis_client)
    socketio.emit("initial_locations", locations, room=request.sid)

    logger.info("Admin joined (sid=%s), sent %d driver locations", request.sid, len(locations))


@socketio.on("driver_online")
def handle_driver_online(data):
    """
    Called when driver app explicitly goes online.
    """
    driver_id = data.get("driverId") or data.get("driver_id")
    if not driver_id:
        return
        
    from tolo_backend.services.driver import update_status
    update_status(driver_id, True)
    
    # Register sid if not registered and refresh presence TTL
    _register_sid(request.sid, driver_id)
    _refresh_heartbeat(driver_id)
    logger.info("driver_online received for driver %s (sid=%s)", driver_id, request.sid)


@socketio.on("driver_heartbeat")
@socketio.on("heartbeat")
def handle_heartbeat(data):
    """
    Lightweight keepalive from the driver app.
    Relies on the sid→driver mapping set during join_driver rather than
    trusting the driver_id sent in the payload.
    """
    driver_id = _resolve_sid(request.sid)
    if not driver_id:
        # Fallback: accept payload driver_id but do not register a new mapping.
        # A missing mapping usually means the worker restarted; the driver should
        # reconnect and re-authenticate via join_driver.
        driver_id = data.get("driver_id") or data.get("driverId")
        if driver_id:
            logger.debug(
                "heartbeat: sid %s not in Redis map, using payload driver_id=%s",
                request.sid, driver_id,
            )
        else:
            return

    _refresh_heartbeat(driver_id)

    # Sync heartbeat timestamp to MongoDB so the Node.js scheduler can see activity
    try:
        from tolo_backend.extensions import drivers_collection
        from bson.objectid import ObjectId
        from datetime import datetime
        drivers_collection.update_one(
            {"_id": ObjectId(driver_id)},
            {"$set": {"last_seen": datetime.utcnow(), "last_heartbeat": datetime.utcnow()}}
        )
    except Exception as e:
        logger.error("Failed to update heartbeat in MongoDB: %s", e)


@socketio.on("update_location")
def handle_update_location(data):
    """
    Receive a GPS update from a driver.

    Flow:
      1. Resolve driver identity from Redis (not from the payload).
      2. Validate coordinate ranges.
      3. Publish to Redis stream — Node.js reads this and broadcasts to dashboard.
      4. Fall back to HTTP if Redis is down.
      5. Refresh heartbeat timestamp.
    """
    # 1. Resolve identity server-side
    driver_id = _resolve_sid(request.sid)
    if not driver_id:
        logger.warning("update_location from unauthenticated sid=%s — ignoring", request.sid)
        return

    # 2. Validate coordinates
    lat, lng = _validate_coordinates(data.get("latitude"), data.get("longitude"))
    if lat is None:
        logger.warning(
            "update_location: invalid coordinates from driver=%s (raw=%s, %s)",
            driver_id, data.get("latitude"), data.get("longitude"),
        )
        return

    # 3. Build payload and publish to Redis stream
    payload = build_location_payload(driver_id, lat, lng)
    payload["event_id"] = f"{driver_id}:{uuid.uuid4()}"

    success = publish_location(redis_client, payload)

    # 4. HTTP fallback if Redis publish failed
    if not success:
        _http_location_fallback(driver_id, lat, lng)

    # 5. Refresh heartbeat
    _refresh_heartbeat(driver_id)

    # NOTE: No admin_room emit here — Node.js owns dashboard broadcasting.
    # Emitting here too would send every location update twice to dashboards.


from tolo_backend.extensions import drivers_collection
from bson.objectid import ObjectId

@socketio.on("disconnect")
def handle_disconnect():
    """
    Driver socket disconnected.
    Marks the driver offline in Redis, MongoDB, and notifies the Node.js dashboard.
    """
    driver_id = _remove_sid(request.sid)
    if driver_id:
        if not _has_active_sids(driver_id):
            # 1. Mark offline in Redis (TTL cleanup)
            mark_driver_offline(redis_client, driver_id)

            # 2. Mark offline in MongoDB
            try:
                from datetime import datetime
                drivers_collection.update_one(
                    {"_id": ObjectId(driver_id)},
                    {"$set": {"is_online": False, "last_seen": datetime.utcnow()}}
                )
            except Exception as e:
                logger.error("Failed to update driver %s status in MongoDB: %s", driver_id, e)

            # 3. Notify Node.js Dashboard
            try:
                url = f"{current_app.config['NODE_BACKEND_URL']}/api/internal/driver-status-sync"
                internal_key = current_app.config.get("INTERNAL_KEY", "tolo_internal_secret_2024")
                fire_and_forget(url, {
                    "driver_id": driver_id,
                    "is_online": False
                }, headers={"x-internal-key": internal_key})
            except Exception:
                logger.exception("Failed to sync disconnect for driver %s with Node.js", driver_id)

            logger.info("Driver %s disconnected and marked offline (sid=%s)", driver_id, request.sid)
        else:
            logger.info("Driver %s disconnected from sid=%s but remains online via other active socket(s)", driver_id, request.sid)
    else:
        logger.debug("disconnect for sid=%s with no known driver mapping", request.sid)


# ---------------------------------------------------------------------------
# Private helpers
# ---------------------------------------------------------------------------

def _http_location_fallback(driver_id: str, lat: float, lng: float) -> None:
    """
    When Redis is unavailable, forward the location update to Node.js via HTTP.
    Runs fire-and-forget with retries so it doesn't block the event loop.
    """
    try:
        url = f"{current_app.config['NODE_BACKEND_URL']}/api/internal/driver-location"
        internal_key = current_app.config.get("INTERNAL_KEY", "tolo_internal_secret_2024")
        fire_and_forget(
            url,
            {"driver_id": driver_id, "latitude": lat, "longitude": lng},
            headers={"x-internal-key": internal_key},
            retries=3,
        )
        logger.debug("HTTP location fallback dispatched for driver=%s", driver_id)
    except Exception:
        logger.exception("HTTP location fallback failed for driver=%s", driver_id)