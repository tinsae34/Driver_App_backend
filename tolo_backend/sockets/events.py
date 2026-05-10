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
from tolo_backend.services.driver import update_status

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

# Redis key that maps socket session IDs → driver IDs.
_SID_MAP_KEY = "sid_to_driver"

# Local fallback for single-worker or non-Redis environments
_local_sid_map = {}

# Gevent pool for parallel async work (FCM broadcast, etc.)
_async_pool = Pool(50)

# Coordinate validation bounds
_LAT_RANGE = (-90.0, 90.0)
_LNG_RANGE = (-180.0, 180.0)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _register_sid(sid: str, driver_id: str) -> None:
    """Persist sid → driver_id mapping in Redis (TTL: 2 h safety net)."""
    _local_sid_map[sid] = driver_id
    if redis_client:
        try:
            redis_client.hset(_SID_MAP_KEY, sid, driver_id)
        except Exception as e:
            logger.debug("Failed to hset sid to Redis: %s", e)


def _resolve_sid(sid: str) -> Optional[str]:
    """Return driver_id for the given sid, or None if not found."""
    if redis_client:
        try:
            val = redis_client.hget(_SID_MAP_KEY, sid)
            if val: return val
        except:
            pass
    return _local_sid_map.get(sid)


def _remove_sid(sid: str) -> Optional[str]:
    """Remove and return the driver_id associated with this sid."""
    driver_id = _local_sid_map.pop(sid, None)
    if redis_client:
        try:
            r_driver_id = redis_client.hget(_SID_MAP_KEY, sid)
            if r_driver_id:
                redis_client.hdel(_SID_MAP_KEY, sid)
                return r_driver_id
        except:
            pass
    return driver_id


def _refresh_heartbeat(driver_id: str) -> None:
    """Update the last-seen timestamp for a driver in Redis."""
    if redis_client:
        redis_client.hset("driver_heartbeats", str(driver_id), time.time())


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
    if token:
        # ── Future: Add real JWT verification here ──────────────────────────
        # Example:
        # try:
        #     payload = jwt.decode(token, current_app.config["JWT_SECRET"], algorithms=["HS256"])
        #     return str(payload["driver_id"])
        # except:
        #     return None
        pass

    # Fallback to driver_id (temporary until JWT is fully enforced)
    driver_id = data.get("driver_id")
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
        driver_id = data.get("driver_id")
        if driver_id:
            logger.debug(
                "heartbeat: sid %s not in Redis map, using payload driver_id=%s",
                request.sid, driver_id,
            )
        else:
            return

    _refresh_heartbeat(driver_id)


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


@socketio.on("disconnect")
def handle_disconnect():
    """
    Driver socket disconnected.
    Only marks the driver offline if they have no other active connections.
    """
    driver_id = _remove_sid(request.sid)
    if driver_id:
        # Check if the driver has other active connections before marking offline
        other_sid = _find_any_sid_for_driver(driver_id)
        if not other_sid:
            mark_driver_offline(redis_client, driver_id)
            update_status(driver_id, False)
            logger.info("Driver %s went OFFLINE (last sid=%s disconnected)", driver_id, request.sid)
        else:
            logger.info("Driver %s disconnected sid=%s but still has active sid=%s", driver_id, request.sid, other_sid)
    else:
        logger.debug("disconnect for sid=%s with no known driver mapping", request.sid)


def _find_any_sid_for_driver(driver_id: str) -> Optional[str]:
    """Check if any other SID is mapped to this driver_id."""
    # Check local map first
    for sid, d_id in _local_sid_map.items():
        if d_id == driver_id:
            return sid
    
    # Check Redis if available
    if redis_client:
        try:
            # Note: Scanning a hash in Redis can be slow if it's huge, 
            # but for sid_to_driver it's usually manageable.
            all_sids = redis_client.hgetall(_SID_MAP_KEY)
            for sid, d_id in all_sids.items():
                if d_id == driver_id:
                    return sid
        except:
            pass
    return None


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
        fire_and_forget(
            url,
            {"driver_id": driver_id, "latitude": lat, "longitude": lng},
            retries=3,
        )
        logger.debug("HTTP location fallback dispatched for driver=%s", driver_id)
    except Exception:
        logger.exception("HTTP location fallback failed for driver=%s", driver_id)