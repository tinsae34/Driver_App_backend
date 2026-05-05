from datetime import datetime
from flask import Blueprint, request, jsonify, current_app
from flask_cors import cross_origin
from bson import ObjectId

from tolo_backend.extensions import drivers_collection, ordersCol, socketio, limiter
from tolo_backend.services.fcm import send_fcm_push_safe, save_driver_fcm_token
from tolo_backend.services.otp import normalize_eth_phone, send_otp, verify_otp
from tolo_backend.services.auth import create_driver_token
from tolo_backend.utils.auth import require_driver_auth
from tolo_backend.utils.async_http import fire_and_forget
from tolo_backend.utils.serializers import serialize_delivery
from tolo_backend.utils.time import get_forced_local_time

driver_bp = Blueprint("driver", __name__, url_prefix="/api/driver")


# ----------------------- LOGIN (no auth — public) -----------------------
@driver_bp.post("/login")
def driver_login():
    data = request.get_json(silent=True) or {}
    driver_id = data.get("driver_id")
    fcm_token = data.get("fcm_token")

    if not driver_id:
        return jsonify({"success": False, "message": "Driver ID required"}), 400

    driver = drivers_collection.find_one({"id": driver_id})
    if not driver:
        return jsonify({"success": False, "message": "Invalid driver ID"}), 404

    if fcm_token:
        save_driver_fcm_token({"id": driver_id}, fcm_token)

    return jsonify({
        "success": True,
        "token": create_driver_token(str(driver["_id"]), driver.get("driver_type", "official")),
        "driver": {
            "login_id": driver["id"],
            "mongodb_id": str(driver["_id"]),
            "name": driver["name"],
            "phone": driver["phone"],
            "vehicle_plate": driver["vehicle_plate"],
            "fcm_token": driver.get("fcm_token"),
        }
    })


# ----------------------- SEND OTP (no auth — public) -----------------------
@driver_bp.post("/send_otp")
@limiter.limit("3 per hour")
def send_otp_route():
    data = request.json
    phone_raw = data.get("phone")
    if not phone_raw:
        return jsonify({"success": False, "message": "Phone required"}), 400

    phone = normalize_eth_phone(phone_raw)
    if not phone:
        return jsonify({"success": False, "message": "Invalid Ethiopian number"}), 400

    driver = drivers_collection.find_one({"phone": phone})
    if not driver:
        return jsonify({"success": False, "message": "Driver not found"}), 404

    success, message = send_otp(phone)
    if not success:
        return jsonify({"success": False, "message": message}), 500

    return jsonify({
        "success": True,
        "message": message,
        "phone": phone,
        "driver_type": driver.get("driver_type", "official"),
    })


# ----------------------- VERIFY OTP (no auth — returns token) -----------------------
@driver_bp.post("/verify_otp")
@cross_origin()
def verify_otp_route():
    try:
        data = request.get_json(silent=True) or {}
        phone_raw = data.get("phone")
        otp_input = data.get("otp")
        fcm_token = data.get("fcm_token")

        if not phone_raw or not otp_input:
            return jsonify({"success": False, "message": "Phone and OTP required"}), 400

        phone = normalize_eth_phone(phone_raw)
        valid, message = verify_otp(phone, otp_input)
        if not valid:
            return jsonify({"success": False, "message": message}), 400

        driver = drivers_collection.find_one({"phone": phone})
        if not driver:
            return jsonify({"success": False, "message": "Driver not registered"}), 404

        # Save FCM token in background — don't block the login response
        if fcm_token:
            def bg_fcm():
                try:
                    drivers_collection.update_one(
                        {"phone": phone},
                        {"$set": {"fcm_token": fcm_token}}
                    )
                    send_fcm_push_safe(fcm_token, "✅ Login Successful", "Welcome back to Tolo!")
                except Exception as e:
                    print(f"Background FCM error: {e}")
            socketio.start_background_task(bg_fcm)

        print(f"✅ Login success: {driver.get('name')}")
        return jsonify({
            "success": True,
            # ✅ JWT token returned — driver stores this and sends with every request
            "token": create_driver_token(str(driver["_id"]), driver.get("driver_type", "official")),
            "driver": {
                "mongodb_id": str(driver["_id"]),
                "driver_type": driver.get("driver_type", "official"),
                "name": driver.get("name"),
                "phone": driver.get("phone"),
                "vehicle_plate": driver.get("vehicle_plate"),
                "fcm_token": fcm_token or driver.get("fcm_token"),
            }
        })

    except Exception as e:
        print(f"🔥 verify_otp crashed: {e}")
        return jsonify({"success": False, "message": "Internal Server Error"}), 500


# ----------------------- PROTECTED ROUTES (require JWT) -----------------------

@driver_bp.get("/<driver_mongo_id>/stats")
@require_driver_auth
def driver_stats(driver_mongo_id):
    try:
        now_local = get_forced_local_time()
        today_start = now_local.replace(hour=0, minute=0, second=0, microsecond=0)

        total = ordersCol.count_documents({"assigned_driver_id": driver_mongo_id})
        today = ordersCol.count_documents({
            "assigned_driver_id": driver_mongo_id,
            "createdAt": {"$gte": today_start},
            "status": {"$in": ["delivered", "successful"]},
        })
        canceled = ordersCol.count_documents({
            "assigned_driver_id": driver_mongo_id,
            "status": "canceled",
        })

        return jsonify({
            "success": True,
            "total_deliveries": total,
            "today_deliveries": today,
            "canceled_deliveries": canceled,
        })
    except Exception as e:
        return jsonify({"success": False, "message": str(e)}), 500


@driver_bp.post("/<driver_mongo_id>/availability")
@require_driver_auth
def set_driver_availability(driver_mongo_id):
    try:
        data = request.get_json()
        is_available = data.get("is_available", False)

        drivers_collection.update_one(
            {"_id": ObjectId(driver_mongo_id)},
            {"$set": {
                "is_working_today": is_available,
                "last_availability_update": datetime.now(),
            }}
        )

        fire_and_forget(
            f"{current_app.config['NODE_BACKEND_URL']}/api/internal/sync-availability",
            {"driver_id": driver_mongo_id, "is_available": is_available}
        )

        return jsonify({"success": True})
    except Exception as e:
        return jsonify({"success": False, "message": str(e)}), 500


@driver_bp.get("/<driver_mongo_id>/wallet")
@require_driver_auth
def get_driver_wallet(driver_mongo_id):
    try:
        driver = drivers_collection.find_one({"_id": ObjectId(driver_mongo_id)})
        if not driver:
            return jsonify({"success": False, "message": "Driver not found"}), 404
        return jsonify({"success": True, "balance": driver.get("balance", 0)})
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500


@driver_bp.post("/<driver_mongo_id>/update_balance")
@require_driver_auth
def update_driver_balance(driver_mongo_id):
    try:
        data = request.json
        new_balance = data.get("balance")
        if new_balance is None:
            return jsonify({"success": False, "message": "New balance required"}), 400

        result = drivers_collection.update_one(
            {"_id": ObjectId(driver_mongo_id)},
            {"$set": {"balance": float(new_balance)}}
        )
        if result.matched_count == 0:
            return jsonify({"success": False, "message": "Driver not found"}), 404

        return jsonify({"success": True, "message": "Balance updated"})
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500


@driver_bp.get("/<driver_mongo_id>/deliveries")
@require_driver_auth
def driver_deliveries(driver_mongo_id):
    deliveries = list(ordersCol.find({"assigned_driver_id": driver_mongo_id}))
    return jsonify({
        "success": True,
        "deliveries": [serialize_delivery(d) for d in deliveries]
    })


@driver_bp.post("/<driver_id>/status")
@require_driver_auth
def update_driver_status(driver_id):
    try:
        data = request.json
        is_online = data.get("is_online", False)

        drivers_collection.update_one(
            {"_id": ObjectId(driver_id)},
            {"$set": {"is_online": is_online}}
        )

        fire_and_forget(
            f"{current_app.config['NODE_BACKEND_URL']}/api/internal/driver-status-sync",
            {"driver_id": driver_id, "is_online": is_online}
        )

        return jsonify({"success": True, "is_online": is_online})
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500


@driver_bp.post("/update-token")
@require_driver_auth
def update_push_token():
    data = request.json
    driver_id = data.get("driver_id")
    fcm_token = data.get("fcm_token")

    if not driver_id or not fcm_token:
        return jsonify({"success": False, "message": "Missing info"}), 400

    result = drivers_collection.update_one(
        {"_id": ObjectId(driver_id)},
        {"$set": {"fcm_token": fcm_token, "expo_push_token": None}}
    )

    if result.matched_count == 0:
        return jsonify({"success": False, "message": "Driver not found"}), 404

    return jsonify({"success": True, "message": "FCM token updated"})