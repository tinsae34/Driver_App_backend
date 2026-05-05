from flask import Blueprint, request, jsonify
from tolo_backend.utils.auth import require_internal_key
from tolo_backend.extensions import socketio, drivers_collection
from tolo_backend.services.internal import notify_driver_logic, notify_all_drivers_logic
from datetime import datetime
from bson.objectid import ObjectId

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

@internal_bp.post("/api/internal/driver-location")
@require_internal_key
def internal_driver_location():
    # Placeholder for the HTTP fallback that calls Node -> Python
    # Since this is Python, this endpoint might be called by Node? 
    # Actually, app.py had a route for this too.
    from tolo_backend.services.location import save_driver_location
    data = request.json
    driver_id = data.get("driver_id")
    lat = data.get("latitude")
    lng = data.get("longitude")
    
    if driver_id and lat is not None and lng is not None:
        save_driver_location(driver_id, lat, lng)
        socketio.emit('driver_location_update', {
            'driver_id': str(driver_id),
            'latitude': lat,
            'longitude': lng
        }, room='admin_room')
        return jsonify({"success": True})
    return jsonify({"success": False, "message": "Invalid data"}), 400
