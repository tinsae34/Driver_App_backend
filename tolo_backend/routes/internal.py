from flask import Blueprint, request, jsonify, current_app
from tolo_backend.utils.auth import require_internal_key
from tolo_backend.extensions import socketio, drivers_collection
from tolo_backend.services.internal import notify_driver_logic, notify_all_drivers_logic, notify_nearby_drivers_logic
from tolo_backend.services.driver import update_status
from datetime import datetime
from bson.objectid import ObjectId
import time
from tolo_backend.services.location import save_driver_location
import tolo_backend.extensions as ext  # Import module, not the variable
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

@internal_bp.post("/api/internal/notify_nearby_drivers")
@require_internal_key
def internal_notify_nearby_drivers():
    data = request.json or {}
    delivery_id = str(data.get("delivery_id", "")).strip()
    driver_ids = data.get("driver_ids", [])
    
    if not delivery_id or not isinstance(driver_ids, list):
        return jsonify({"success": False, "message": "Missing delivery_id or driver_ids (must be list)"}), 400
        
    success, error, count = notify_nearby_drivers_logic(delivery_id, driver_ids)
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

        # =====================================================
        # VALIDATION
        # =====================================================

        if not driver_id:
            return jsonify({
                "success": False,
                "message": "Missing driver_id"
            }), 400

        if lat is None or lng is None:
            return jsonify({
                "success": False,
                "message": "Missing coordinates"
            }), 400

        try:

            lat = float(lat)
            lng = float(lng)

            if accuracy is not None:
                accuracy = float(accuracy)

        except (ValueError, TypeError):

            return jsonify({
                "success": False,
                "message": "Coordinates must be numeric"
            }), 400

        # =====================================================
        # GPS RANGE
        # =====================================================

        if not (-90 <= lat <= 90):
            return jsonify({
                "success": False,
                "message": "Invalid latitude"
            }), 400

        if not (-180 <= lng <= 180):
            return jsonify({
                "success": False,
                "message": "Invalid longitude"
            }), 400

        # =====================================================
        # FILTER BAD GPS
        # =====================================================

        if accuracy is not None and accuracy > 100:

            return jsonify({
                "success": True,
                "filtered": True
            })

        # =====================================================
        # THROTTLE
        # =====================================================

        throttle_key = f"loc_throttle:{driver_id}"

        if ext.redis_client:

            try:

                is_new = ext.redis_client.set(
                    throttle_key,
                    "1",
                    ex=5,
                    nx=True
                )

                if not is_new:

                    save_driver_location(
                        ext.redis_client,
                        str(driver_id),
                        lat,
                        lng,
                        accuracy
                    )

                    return jsonify({
                        "success": True,
                        "throttled": True
                    })

            except Exception:
                pass

        # =====================================================
        # DRIVER LOOKUP
        # =====================================================

        d_oid = safe_object_id(driver_id)

        query = (
            {"_id": d_oid}
            if d_oid
            else {"id": str(driver_id).strip()}
        )

        driver = drivers_collection.find_one(
            query,
            {
                "_id": 1,
                "is_online": 1,
                "name": 1
            }
        )

        if not driver:

            return jsonify({
                "success": False,
                "message": "Driver not found"
            }), 404

        driver_mongo_id = str(driver["_id"])

        now_utc = datetime.utcnow()

        # =====================================================
        # REDIS HEARTBEAT TTL
        # =====================================================

        was_present_in_redis = False
        if ext.redis_client:

            try:

                presence_key = f"driver_presence:{driver_mongo_id}"
                was_present_in_redis = bool(ext.redis_client.exists(presence_key))

                ext.redis_client.set(
                    f"driver_alive:{driver_mongo_id}",
                    "1",
                    ex=30  # Changed from 60 to 30 seconds to match heartbeat monitor
                )
                ext.redis_client.set(
                    presence_key,
                    "online",
                    ex=45
                )
                ext.redis_client.set(
                    f"driver_heartbeat:{driver_mongo_id}",
                    now_utc.isoformat() + "Z",
                    ex=86400
                )
                
                # Add driver to active set for heartbeat monitoring
                ext.redis_client.sadd("active_drivers_set", driver_mongo_id)
                
                print(f"🔍 HTTP location: Set driver_alive, presence, and heartbeat for {driver_mongo_id}")

            except Exception as e:

                current_app.logger.warning(
                    f"Redis heartbeat/presence failed: {e}"
                )

        # =====================================================
        # ONLINE TRANSITION
        # =====================================================

        became_online = drivers_collection.update_one(
            {
                "_id": driver["_id"],
                "is_online": False
            },
            {
                "$set": {
                    "is_online": True,
                    "last_seen": now_utc,
                    "last_heartbeat": now_utc
                }
            }
        ).modified_count > 0

        # If MongoDB is already online, but Redis presence key was missing (out of sync),
        # we treat it as became_online to trigger the status sync and socket emit.
        if not became_online and ext.redis_client and not was_present_in_redis:
            became_online = True

        # lightweight heartbeat update
        if not became_online:

            drivers_collection.update_one(
                {"_id": driver["_id"]},
                {
                    "$set": {
                        "last_seen": now_utc
                    }
                }
            )

        # =====================================================
        # ONLINE EVENT
        # =====================================================

        if became_online:

            current_app.logger.info(
                f"🟢 Driver online: {driver_mongo_id}"
            )

            socketio.emit(
                "driver_status_updated",
                {
                    "driver_id": driver_mongo_id,
                    "is_online": True,
                    "last_seen": now_utc.isoformat() + "Z"
                },
                room="admin_room"
            )

            try:

                fire_and_forget(
                    f"{current_app.config['NODE_BACKEND_URL']}/api/internal/driver-status-sync",
                    {
                        "driver_id": driver_mongo_id,
                        "is_online": True
                    }
                )

            except Exception:
                pass

        # =====================================================
        # REDIS LOCATION STREAM
        # =====================================================

        success = save_driver_location(
            ext.redis_client,
            driver_mongo_id,
            lat,
            lng,
            accuracy
        )

        # =====================================================
        # NODE LIVE MAP
        # =====================================================

        try:

            fire_and_forget(
                f"{current_app.config['NODE_BACKEND_URL']}/api/internal/driver-location",
                {
                    "driver_id": driver_mongo_id,
                    "latitude": lat,
                    "longitude": lng,
                    "accuracy": accuracy or 0,
                    "timestamp": now_utc.isoformat() + "Z"
                }
            )

        except Exception:
            pass

        return jsonify({
            "success": True,
            "redis_sync": success
        })

    except Exception as e:

        current_app.logger.error(
            f"❌ driver-location error: {e}",
            exc_info=True
        )

        return jsonify({
            "success": False,
            "message": "Internal Server Error"
        }), 500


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
