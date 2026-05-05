import json
import time

from flask import request, current_app
from flask_socketio import join_room

from tolo_backend.extensions import socketio, redis_client
from tolo_backend.utils.async_http import fire_and_forget
from tolo_backend.services.location import (
    build_location_payload,
    publish_location,
    mark_driver_offline,
    get_all_driver_locations,
)

_sid_to_driver: dict = {}


@socketio.on("join_driver")
def handle_join_driver(data):
    driver_id = str(data.get("driver_id", ""))
    if driver_id:
        join_room(driver_id)
        _sid_to_driver[request.sid] = driver_id
        print(f"📡 Driver {driver_id} joined room (sid={request.sid})")


@socketio.on("join_admin_room")
def handle_join_admin_room():
    join_room("admin_room")
    locations = get_all_driver_locations(redis_client)
    socketio.emit("initial_locations", locations, room=request.sid)
    print(f"📡 Admin joined, sent {len(locations)} active driver locations")


@socketio.on("heartbeat")
def handle_heartbeat(data):
    driver_id = data.get("driver_id")
    if not driver_id:
        return
    if redis_client:
        redis_client.hset("driver_heartbeats", str(driver_id), time.time())
    _sid_to_driver.setdefault(request.sid, str(driver_id))


@socketio.on("update_location")
def handle_update_location(data):
    driver_id = data.get("driver_id")
    lat = data.get("latitude")
    lng = data.get("longitude")

    if not driver_id or lat is None or lng is None:
        return

    payload = build_location_payload(driver_id, lat, lng)
    payload["event_id"] = f"{driver_id}:{payload['updated_at']}"

    # 1. Redis stream + snapshot (Node.js reads stream → broadcasts to dashboard)
    success = publish_location(redis_client, payload)

    # 2. HTTP fallback if Redis is down
    if not success:
        _http_location_fallback(str(driver_id), lat, lng)

    # 3. Refresh heartbeat
    if redis_client:
        redis_client.hset("driver_heartbeats", str(driver_id), time.time())

    # NOTE: No admin_room emit here — Node.js owns dashboard broadcasting.
    # Emitting here too would send every update twice to dashboard clients.


def _delayed_offline_check(app, driver_id):
    import gevent
    gevent.sleep(10)
    with app.app_context():
        last_seen = redis_client.hget("driver_heartbeats", driver_id)
        if not last_seen or (time.time() - float(last_seen)) > 10:
            print(f"🔴 Driver {driver_id} failed 10s reconnect window. Forcing offline.")
            redis_client.hdel("driver_heartbeats", driver_id)
            from tolo_backend.services.driver import update_status
            update_status(driver_id, False)
            socketio.emit("driver_status_updated", {"driver_id": driver_id, "is_online": False}, room="admin_room")


@socketio.on("disconnect")
def handle_disconnect():
    driver_id = _sid_to_driver.pop(request.sid, None)
    if driver_id:
        # Soft offline — removes TTL key, last known position stays briefly
        # so the map doesn't flicker on brief reconnects
        mark_driver_offline(redis_client, driver_id)
        print(f"🔌 Disconnected driver={driver_id}")
        
        # Start a 10s delayed task to forcefully mark offline if they don't reconnect
        import gevent
        app = current_app._get_current_object()
        gevent.spawn(_delayed_offline_check, app, driver_id)


def _http_location_fallback(driver_id: str, lat: float, lng: float):
    url = f"{current_app.config['NODE_BACKEND_URL']}/api/internal/driver-location"
    fire_and_forget(url, {"driver_id": driver_id, "latitude": lat, "longitude": lng})