from flask import Blueprint, request, jsonify, current_app
from tolo_backend.utils.auth import require_internal_key
from tolo_backend.extensions import socketio, drivers_collection
from tolo_backend.services.internal import notify_driver_logic, notify_all_drivers_logic
from tolo_backend.services.driver import update_status
from datetime import datetime
from bson.objectid import ObjectId
import time
from tolo_backend.services.location import save_driver_location
from tolo_backend.extensions import redis_client
from tolo_backend.utils.async_http import fire_and_forget

internal_bp = Blueprint("internal", __name__)

@internal_bp.post("/api/internal/notify_driver")
@require_internal_key
def internal_notify_driver():
    data = request.json
    driver_id = str(data.get("driver_id", "")).strip()
    delivery_id = str(data.get("delivery_id", "")).strip()
    
    success, error = notify_driver_logic(driver_id, delivery_id)
    if not success:
        return jsonify({"success": False, "message": error}), 404
    
    return jsonify({"success": True})

@internal_bp.post("/api/internal/notify_all_drivers")
@require_internal_key
def internal_notify_all_drivers():
    data = request.json
    delivery_id = str(data.get("delivery_id", "")).strip()
    
    success, error, count = notify_all_drivers_logic(delivery_id)
    if not success:
        return jsonify({"success": False, "message": error}), 404
    
    return jsonify({"success": True, "notified_count": count})

@internal_bp.post("/api/internal/sync_order")
@require_internal_key
def internal_sync_order():
    data = request.json
    order_id = data.get("order_id")
    if not order_id:
        return jsonify({"success": False, "message": "order_id required"}), 400

    socketio.emit('order_status_updated', {"order_id": str(order_id)})
    return jsonify({"success": True})

@internal_bp.post("/api/internal/wallet_update")
@require_internal_key
def internal_wallet_update():
    data = request.json
    driver_id = data.get("driver_id")
    balance = data.get("balance")

    if not driver_id:
        return jsonify({"success": False, "message": "driver_id required"}), 400

    payload = {
        "driver_id": str(driver_id),
        "balance": balance,
        "updated_at": datetime.now().isoformat()
    }

    socketio.emit("wallet_updated", payload, room=str(driver_id))
    return jsonify({"success": True})

def safe_object_id(id_str):
    try:
        return ObjectId(str(id_str).strip())
    except Exception:
        return None

@internal_bp.post("/api/internal/driver-location")
@require_internal_key
def internal_driver_location():
    try:
        data = request.json or {}
        driver_id = data.get("driver_id")
        lat = data.get("latitude")
        lng = data.get("longitude")
        accuracy = data.get("accuracy")

        # 1. Validation & Payload Parsing
        if not driver_id:
            return jsonify({"success": False, "message": "Missing driver_id"}), 400
        
        if lat is None or lng is None:
            return jsonify({"success": False, "message": "Missing coordinates"}), 400

        try:
            lat = float(lat)
            lng = float(lng)
            if accuracy is not None:
                accuracy = float(accuracy)
        except (ValueError, TypeError):
            return jsonify({"success": False, "message": "Coordinates/accuracy must be numeric"}), 400

        # Geo-bounds checking
        if not (-90.0 <= lat <= 90.0) or not (-180.0 <= lng <= 180.0):
            return jsonify({"success": False, "message": "Coordinates out of geographic range"}), 400

        # 2. Database update and reconnect handling
        d_oid = safe_object_id(driver_id)
        query = {"_id": d_oid} if d_oid else {"id": str(driver_id).strip()}

        driver = drivers_collection.find_one(query, {"is_online": 1, "name": 1})
        if not driver:
            current_app.logger.warning(f"⚠️ Heartbeat/Location update received for unregistered driver: {driver_id}")
            return jsonify({"success": False, "message": "Driver not found"}), 404

        driver_mongo_id = str(driver["_id"])
        was_online = driver.get("is_online", False)

        now_utc = datetime.utcnow()
        update_fields = {
            "latitude": lat,
            "longitude": lng,
            "accuracy": accuracy if accuracy is not None else 0.0,
            "last_seen": now_utc,
            "last_heartbeat": now_utc,
            "last_location_update": now_utc,
            "is_online": True
        }

        # Thread-safe direct atomic update
        drivers_collection.update_one({"_id": driver["_id"]}, {"$set": update_fields})

        # Transition handling (reconnect)
        if not was_online:
            current_app.logger.info(f"🟢 Driver {driver_mongo_id} ({driver.get('name', 'Unknown')}) reconnected/came online.")
            from tolo_backend.services.driver import update_status
            update_status(driver_mongo_id, True)
            socketio.emit(
                "driver_status_updated",
                {
                    "driver_id": driver_mongo_id,
                    "is_online": True,
                    "last_seen": now_utc.isoformat() + "Z"
                },
                room="admin_room"
            )

        # 3. Publish to Redis (real-time stream tracking)
        success = save_driver_location(redis_client, driver_mongo_id, lat, lng, accuracy)

        # Update heartbeat hash in Redis for fast access/legacy compatibility if needed
        if redis_client:
            try:
                redis_client.hset("driver_heartbeats", driver_mongo_id, str(time.time()))
            except Exception as re:
                current_app.logger.error(f"Failed to update Redis heartbeat hash: {re}")

        # 4. Notify Node.js dashboard directly — guaranteed delivery for live map updates.
        # This bypasses the Redis stream consumer and emits driver_location_updated immediately.
        # Runs non-blocking via gevent so it does NOT slow down the GPS response.
        try:
            node_location_url = f"{current_app.config['NODE_BACKEND_URL']}/api/internal/driver-location"
            fire_and_forget(node_location_url, {
                "driver_id": driver_mongo_id,
                "latitude": lat,
                "longitude": lng,
                "accuracy": accuracy if accuracy is not None else 0.0,
                "timestamp": now_utc.isoformat() + "Z"
            })
        except Exception as fe:
            current_app.logger.warning(f"⚠️ Could not notify Node.js of location update: {fe}")

        return jsonify({"success": True, "redis_sync": success})

    except Exception as e:
        current_app.logger.error(f"❌ Error in /api/internal/driver-location: {e}", exc_info=True)
        return jsonify({"success": False, "message": "Internal Server Error"}), 500


@internal_bp.post("/api/internal/driver-offline")
@require_internal_key
def internal_driver_offline():
    data = request.json or {}
    driver_id = data.get("driver_id")
    if not driver_id:
        return jsonify({"success": False, "message": "driver_id required"}), 400

    d_oid = safe_object_id(driver_id)
    query = {"_id": d_oid} if d_oid else {"id": str(driver_id).strip()}
    driver = drivers_collection.find_one(query)
    if not driver:
        return jsonify({"success": False, "message": "Driver not found"}), 404

    update_status(str(driver["_id"]), False)
    return jsonify({"success": True})
