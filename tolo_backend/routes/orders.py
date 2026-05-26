from datetime import datetime
from flask import Blueprint, request, jsonify, current_app
from bson import ObjectId

from tolo_backend.extensions import ordersCol, socketio
from tolo_backend.services.wallet import deduct_commission
from tolo_backend.utils.auth import require_driver_auth
from tolo_backend.utils.async_http import fire_and_forget
from tolo_backend.utils.time import get_forced_local_time

orders_bp = Blueprint("orders", __name__, url_prefix="/api/orders")


@orders_bp.post("/assign")
@require_driver_auth
def assign_delivery():
    data = request.json
    delivery_id = data.get("delivery_id")
    driver_id = data.get("driver_id")

    if not delivery_id or not driver_id:
        return jsonify({"success": False, "message": "delivery_id and driver_id required"}), 400

    try:
        delivery_oid = ObjectId(delivery_id)
    except Exception:
        return jsonify({"success": False, "message": "Invalid delivery_id"}), 400

    result = ordersCol.update_one(
        {"_id": delivery_oid},
        {"$set": {
            "assigned_driver_id": str(driver_id),
            "status": "assigned",
            "assigned_at": datetime.utcnow(),
        }}
    )

    if result.matched_count == 0:
        return jsonify({"success": False, "message": "Delivery not found"}), 404

    delivery = ordersCol.find_one({"_id": delivery_oid})
    delivery["_id"] = str(delivery["_id"])

    socketio.emit("new_delivery", delivery, room=driver_id)
    return jsonify({"success": True, "delivery": delivery})


@orders_bp.post("/<order_id>/accept")
@require_driver_auth
def accept_order(order_id):
    try:
        data = request.json
        driver_id = data.get("driver_id")

        if not ObjectId.is_valid(order_id):
            return jsonify({"success": False, "message": "Invalid Order ID format"}), 400

        forced_now = get_forced_local_time()

        update_result = ordersCol.update_one(
            {
                "_id": ObjectId(order_id),
                "status": {"$in": ["new", "pending", "assigned"]},
            },
            {"$set": {
                "status": "accepted",
                "assigned_driver_id": driver_id,
                "accepted_at": forced_now,
            }}
        )

        if update_result.matched_count == 0:
            return jsonify({"success": False, "message": "Order already taken or not found"}), 400

        sync_data = {
            "_id": str(order_id),
            "order_id": str(order_id),
            "assigned_driver_id": driver_id,
            "status": "accepted",
            "accepted_at": forced_now.isoformat(),
        }

        socketio.emit("order_status_updated", sync_data)
        fire_and_forget(f"{current_app.config['NODE_BACKEND_URL']}/api/internal/status-sync", sync_data)

        return jsonify({"success": True})

    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500


@orders_bp.post("/<order_id>/pickup")
@require_driver_auth
def pickup_order(order_id):
    try:
        order = ordersCol.find_one({"_id": ObjectId(order_id)})
        if not order:
            return jsonify({"success": False, "message": "Order not found"}), 404

        ordersCol.update_one(
            {"_id": ObjectId(order_id)},
            {"$set": {"status": "picked_up", "picked_up_at": get_forced_local_time()}}
        )

        sync_data = {"order_id": str(order_id), "status": "picked_up"}
        socketio.emit("order_status_updated", sync_data)
        fire_and_forget(f"{current_app.config['NODE_BACKEND_URL']}/api/internal/status-sync", sync_data)

        return jsonify({"success": True})

    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500


@orders_bp.post("/<order_id>/complete")
@require_driver_auth
def complete_order(order_id):
    try:
        forced_now = get_forced_local_time()
        order = ordersCol.find_one({"_id": ObjectId(order_id)})
        if not order:
            return jsonify({"success": False, "message": "Order not found"}), 404

        ordersCol.update_one(
            {"_id": ObjectId(order_id)},
            {"$set": {"status": "delivered", "completed_at": forced_now}}
        )

        sync_data = {
            "order_id": str(order_id),
            "status": "delivered",
            "completed_at": forced_now.isoformat(),
        }

        socketio.emit("order_status_updated", sync_data)
        fire_and_forget(f"{current_app.config['NODE_BACKEND_URL']}/api/internal/status-sync", sync_data)
        deduct_commission(order)

        return jsonify({"success": True})

    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500


@orders_bp.post("/<order_id>/reject")
@require_driver_auth
def reject_order(order_id):
    try:
        forced_now = get_forced_local_time()
        order = ordersCol.find_one({"_id": ObjectId(order_id)})
        if not order:
            return jsonify({"success": False, "message": "Order not found"}), 404

        ordersCol.update_one(
            {"_id": ObjectId(order_id)},
            {"$set": {
                "status": "rejected",
                "rejected_at": forced_now,
                "assigned_driver_id": None,
            }}
        )

        sync_data = {
            "order_id": str(order_id),
            "status": "rejected",
            "rejected_at": forced_now.isoformat(),
        }

        socketio.emit("order_status_updated", sync_data)
        fire_and_forget(f"{current_app.config['NODE_BACKEND_URL']}/api/internal/status-sync", sync_data)

        return jsonify({"success": True})

    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500