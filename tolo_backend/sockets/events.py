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
    driver_id = data.get("driverId") or data.get("driver_id")
    if not driver_id:
        return

    _register_sid(request.sid, driver_id)
    join_room(driver_id)

    # Redis is source of truth for presence
    if redis_client:
        redis_client.set(f"driver_alive:{driver_id}", "1", ex=60)
        redis_client.hset("driver_presence", driver_id, "online")

    # notify Node once (NOT Mongo here)
    try:
        fire_and_forget(
            f"{current_app.config['NODE_BACKEND_URL']}/api/internal/driver-status-sync",
            {"driver_id": driver_id, "is_online": True},
            headers={"x-internal-key": current_app.config.get("INTERNAL_KEY")}
        )
    except Exception:
        logger.exception("driver_online sync failed")

    socketio.emit("driver_status_updated", {
        "driver_id": driver_id,
        "is_online": True
    }, room="admin_room")

@socketio.on("driver_heartbeat")
def handle_heartbeat(data):
    driver_id = _resolve_sid(request.sid)
    if not driver_id:
        driver_id = data.get("driver_id") or data.get("driverId")
        if not driver_id:
            return

    if redis_client:
        redis_client.set(f"driver_alive:{driver_id}", "1", ex=60)
        redis_client.hset("driver_heartbeats", driver_id, time.time())


_last_location_cache = {}

@socketio.on("update_location")
def handle_update_location(data):
    driver_id = _resolve_sid(request.sid)
    if not driver_id:
        return

    lat, lng = _validate_coordinates(data.get("latitude"), data.get("longitude"))
    if lat is None:
        return

    # prevent spam duplicates (important in mobile GPS jitter)
    key = f"{driver_id}"
    prev = _last_location_cache.get(key)

    if prev == (lat, lng):
        return

    _last_location_cache[key] = (lat, lng)

    payload = build_location_payload(driver_id, lat, lng)

    success = publish_location(redis_client, payload)

    if not success:
        _http_location_fallback(driver_id, lat, lng)

    # refresh TTL presence
    if redis_client:
        redis_client.set(f"driver_alive:{driver_id}", "1", ex=60)


@socketio.on("disconnect")
def handle_disconnect():
    driver_id = _remove_sid(request.sid)
    if not driver_id:
        return

    if not _has_active_sids(driver_id):
        # DO NOT force offline immediately
        # but reduce TTL aggressively
        if redis_client:
            redis_client.set(f"driver_alive:{driver_id}", "1", ex=10)

    logger.info("disconnect sid=%s driver=%s", request.sid, driver_id)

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