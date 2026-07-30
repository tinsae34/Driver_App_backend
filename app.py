from gevent import monkey
monkey.patch_all()
from datetime import datetime, timedelta, timezone
import os
import json
from flask import Flask, request, jsonify
from flask.cli import load_dotenv
from flask_cors import CORS, cross_origin
from flask_compress import Compress
from flask_socketio import SocketIO, join_room
from pymongo import MongoClient
from bson.objectid import ObjectId
import random
import requests
import redis
import firebase_admin
from firebase_admin import credentials, messaging
import gevent
from functools import wraps
# ----------------------- CONFIG -----------------------
load_dotenv()

AFRO_MESSAGE_API_KEY = os.getenv("AFRO_MESSAGE_API_KEY")
SENDER_ID = os.getenv("AFRO_SENDER_ID")
MONGO_URI = os.getenv("MONGO_URI")
DB_NAME = os.getenv("MONGO_DB_NAME", "drivers")
NODE_BACKEND_URL = os.getenv("DASHBOARD_BACKEND_URL", "https://dashboardbackend-production-9969.up.railway.app").rstrip("/")
INTERNAL_KEY = os.getenv("INTERNAL_SECRET_KEY", "tolo_internal_secret_2024")

# Redis for location pub/sub
REDIS_URL = os.getenv("REDIS_URL")
redis_client = None
if REDIS_URL:
    try:
        redis_client = redis.from_url(REDIS_URL, decode_responses=True)
        redis_client.ping()
        print("✅ Redis connected")
    except Exception as e:
        print(f"⚠️ Redis connection failed: {e}")
        redis_client = None

firebase_key_env = os.getenv("FIREBASE_KEY")
if firebase_key_env:
    try:
        cred_dict = json.loads(firebase_key_env)
        cred = credentials.Certificate(cred_dict)
    except Exception as e:
        print(f"⚠️ Failed to parse FIREBASE_KEY env var: {e}")
        cred = credentials.Certificate("firebase-key1.json")
else:
    cred = credentials.Certificate("firebase-key1.json")

firebase_admin.initialize_app(cred)


app = Flask(__name__)

# Enable compression for all responses (60-80% size reduction)
Compress(app)

CORS(app, resources={
    r"/api/*": {
        "origins": [
            "https://front1-production-a03b.up.railway.app", 
            "*" 
        ],
        "methods": ["GET", "POST", "OPTIONS", "PUT", "DELETE"],
        "allow_headers": [
            "Content-Type", 
            "Authorization", 
            "x-internal-key"
        ]
    }
})
socketio_kwargs = {
    "cors_allowed_origins": "*",
    "async_mode": 'gevent',
    "ping_timeout": 15,
    "ping_interval": 10,
    "manage_session": False
}
if REDIS_URL and redis_client:
    socketio_kwargs["message_queue"] = REDIS_URL

socketio = SocketIO(app, **socketio_kwargs)

client = MongoClient(MONGO_URI, maxPoolSize=200, serverSelectionTimeoutMS=5000)

db_orders = client["tolo_delivery"]
ordersCol = db_orders["deliveries"]

db_drivers = client["drivers"]
drivers_collection = db_drivers["drivers"]
otps_collection = db_drivers["otps"]

# INTERNAL_KEY hardcoded above

def require_internal_key(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        if request.headers.get("x-internal-key") != INTERNAL_KEY:
            return jsonify({"success": False, "message": "Unauthorized"}), 401
        return f(*args, **kwargs)
    return decorated

# Global store for live driver locations (fallback)
driver_locations = {}

def get_all_driver_locations():
    """Retrieve all driver locations from Redis, fallback to in-memory dict."""
    if redis_client:
        try:
            locations = redis_client.hgetall("driver_locations")
            return {d_id: json.loads(loc) for d_id, loc in locations.items()}
        except Exception as e:
            print(f"⚠️ Redis hgetall error: {e}")
            return driver_locations
    return driver_locations

def save_driver_location(driver_id, lat, lng):
    """Save driver location to Redis, fallback to in-memory dict."""
    driver_id_str = str(driver_id)
    loc_data = {
        'latitude': lat,
        'longitude': lng,
        'updated_at': datetime.now(timezone.utc).isoformat()
    }
    
    if redis_client:
        try:
            redis_client.hset("driver_locations", driver_id_str, json.dumps(loc_data))
        except Exception as e:
            print(f"⚠️ Redis hset error: {e}")
            driver_locations[driver_id_str] = loc_data
    else:
        driver_locations[driver_id_str] = loc_data
        
    return loc_data

# ----------------------- HELPER -----------------------
def get_forced_local_time():
    import pytz
    addis_tz = pytz.timezone('Africa/Addis_Ababa')
    now_addis = datetime.now(addis_tz)
    return now_addis.replace(tzinfo=None)

def normalize_eth_phone(phone: str):
    phone = phone.strip()
    if phone.startswith("09"):
        return "+251" + phone[1:]
    elif phone.startswith("9"):
        return "+251" + phone
    elif phone.startswith("+251"):
        return phone
    else:
        return None

# ----------------------- FCM PUSH -----------------------
def send_fcm_push_safe(fcm_token, title, body, data=None):
    if not fcm_token:
        print("⚠️ No FCM token provided, skipping push.")
        return False
    try:
        # Prepare the data payload
        # We put title and body inside 'data' so the OS doesn't auto-display it
        payload_data = {
            "title": str(title),
            "body": str(body),
        }
        
        # Merge with any extra data (like orderId or type)
        if data:
            for k, v in data.items():
                payload_data[k] = str(v)

        message = messaging.Message(
            # 🚨 IMPORTANT: 'notification' is removed to avoid duplicates
            android=messaging.AndroidConfig(
                priority="high",
            ),
            token=fcm_token,
            data=payload_data
        )

        response = messaging.send(message)
        print(f"🚀 Data-only FCM sent: {response}")
        return True

    except (messaging.UnregisteredError, messaging.InvalidArgumentError):
        print(f"❌ Invalid FCM token {fcm_token}, removing from DB")
        drivers_collection.update_many({"fcm_token": fcm_token}, {"$unset": {"fcm_token": ""}})
        return False
    except Exception as e:
        print(f"❌ FCM send error: {e}")
        return False
        
def save_driver_fcm_token(driver_filter, fcm_token):
    if not fcm_token: return
    try:
        drivers_collection.update_one(driver_filter, {"$set": {"fcm_token": fcm_token}})
        send_fcm_push_safe(fcm_token, "✅ Login Successful", "Welcome back to Tolo Delivery!")
    except Exception as e:
        print(f"❌ Error saving token: {e}")


@app.get("/api/health")
def health_check():
    return jsonify({"success": True, "status": "ok", "time": get_forced_local_time().isoformat()})

# ----------------------- DRIVER LOGIN -----------------------
@app.post("/api/driver/login")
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
        driver["fcm_token"] = fcm_token
    driver["_id"] = str(driver["_id"])

    return jsonify({
        "success": True,
        "driver": {
            "login_id": driver["id"],
            "mongodb_id": str(driver["_id"]),
            "name": driver["name"],
            "phone": driver["phone"],
            "vehicle_plate": driver["vehicle_plate"],
            "fcm_token": driver.get("fcm_token")
        }
    })

# ----------------------- DRIVER STATS -----------------------
@app.get("/api/driver/<driver_mongo_id>/stats")
def driver_stats(driver_mongo_id):
    try:
        now_local = get_forced_local_time()
        today_start = now_local.replace(hour=0, minute=0, second=0, microsecond=0)

        total_deliveries = ordersCol.count_documents({"assigned_driver_id": driver_mongo_id})
        today_deliveries = ordersCol.count_documents({
            "assigned_driver_id": driver_mongo_id,
            "createdAt": {"$gte": today_start},
            "status": {"$in": ["delivered", "successful"]}
        })
        canceled_deliveries = ordersCol.count_documents({
            "assigned_driver_id": driver_mongo_id,
            "status": "canceled"
        })

        return jsonify({
            "success": True,
            "total_deliveries": total_deliveries,
            "today_deliveries": today_deliveries,
            "canceled_deliveries": canceled_deliveries
        })
    except Exception as e:
        return jsonify({"success": False, "message": str(e)}), 500

@app.post("/api/driver/<driver_mongo_id>/availability")
def set_driver_availability(driver_mongo_id):
    try:
        data = request.get_json()
        is_available = data.get("is_available", False)
        
        # 1. Update the database
        drivers_collection.update_one(
            {"_id": ObjectId(driver_mongo_id)},
            {"$set": {
                "is_working_today": is_available,
                "last_availability_update": datetime.now()
            }}
        )
        
        # 2. Forward to Node.js Dashboard (Real-time Sync)
        try:
            requests.post(f"{NODE_BACKEND_URL}/api/internal/sync-availability", json={
                "driver_id": driver_mongo_id,
                "is_available": is_available
            }, headers={"x-internal-key": INTERNAL_KEY}, timeout=3)
        except Exception as e:
            print(f"⚠️ Failed to notify Dashboard (Availability): {e}")
            
        return jsonify({"success": True})
    except Exception as e:
        return jsonify({"success": False, "message": str(e)}), 500

# ----------------------- DRIVER WALLET -----------------------
@app.get("/api/driver/<driver_mongo_id>/wallet")
def get_driver_wallet(driver_mongo_id):
    try:
        driver = drivers_collection.find_one({"_id": ObjectId(driver_mongo_id)})
        if not driver:
            return jsonify({"success": False, "message": "Driver not found"}), 404
        
        return jsonify({
            "success": True,
            "balance": driver.get("balance", 0)
        })
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500

@app.post("/api/internal/wallet_update")
@require_internal_key
def internal_wallet_update():
    """
    Sync wallet update from Node.js dashboard.
    Broadcasts 'wallet_updated' to the specific driver's app.
    """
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
    print(f"💰 Sync: Broadcasted wallet update for driver {driver_id}: {balance}")
    return jsonify({"success": True})

# ----------------------- DELIVERY ASSIGN -----------------------
@app.post("/api/delivery/assign")
def assign_delivery():
    data = request.json
    delivery_id = data.get("delivery_id")
    driver_id = data.get("driver_id")

    if not delivery_id or not driver_id:
        return jsonify({"success": False, "message": "delivery_id and driver_id required"}), 400

    try:
        delivery_oid = ObjectId(delivery_id)
    except:
        return jsonify({"success": False, "message": "Invalid delivery_id"}), 400

    result = ordersCol.update_one(
        {"_id": delivery_oid},
        {"$set": {
            "assigned_driver_id": str(driver_id),  # <- force string
            "status": "assigned",
            "assigned_at": datetime.utcnow()
        }}
    )

    if result.matched_count == 0:
        return jsonify({"success": False, "message": "Delivery not found"}), 404

    delivery = ordersCol.find_one({"_id": delivery_oid})
    delivery["_id"] = str(delivery["_id"])

    socketio.emit("new_delivery", delivery, room=driver_id)
    return jsonify({"success": True, "delivery": delivery})

@app.get("/api/driver/<driver_mongo_id>/deliveries")
def driver_deliveries(driver_mongo_id):
    deliveries = list(ordersCol.find({"assigned_driver_id": driver_mongo_id}))
    for d in deliveries:
        d["_id"] = str(d["_id"])
        # Serialize datetime fields with explicit +03:00 Addis Ababa offset.
        # Without this, JavaScript parses naive datetimes as device-local time,
        # which causes yesterday's late-night orders to appear as "today" if the
        # device clock or server epoch is even slightly off.
        for date_field in ("completed_at", "accepted_at", "picked_up_at", "assigned_at", "rejected_at", "createdAt"):
            val = d.get(date_field)
            if val and isinstance(val, datetime):
                d[date_field] = val.strftime("%Y-%m-%dT%H:%M:%S+03:00")
    return jsonify({"success": True, "deliveries": deliveries})

# ----------------------- SEND OTP -----------------------

@app.post("/api/driver/send_otp")
def send_otp():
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

    otp = str(random.randint(1000, 9999))
    now_utc = datetime.now(timezone.utc)
    expires_at = now_utc + timedelta(minutes=10) 
    
    print(f"🎫 Generated OTP for {phone}: {otp} (Expires UTC: {expires_at})")

    otps_collection.update_one(
        {"phone": phone}, 
        {"$set": {"otp": otp, "expires_at": expires_at}}, 
        upsert=True
    )
    try:
        url = "https://api.afromessage.com/api/send"
        params = {
            "from": SENDER_ID,
            "sender": "Tolo ET",
            "to": phone,
            "message": f"Your Tolo Delivery OTP is: {otp}",
            "callback": ""
        }
        headers = {"Authorization": f"Bearer {AFRO_MESSAGE_API_KEY}"}
        resp = requests.get(url, params=params, headers=headers, timeout=10)
        resp.raise_for_status()
    except requests.exceptions.RequestException as e:
        print("AfroMessage GET SMS Error:", e)
        return jsonify({"success": False, "message": "Failed to send OTP"}), 500

    print(f"OTP sent to {phone}: {otp}")
    return jsonify({"success": True, "message": "OTP sent", "phone": phone, "driver_type": driver.get("driver_type", "official")})

@app.post("/api/driver/verify_otp")
@cross_origin()
def verify_otp():
    try:
        print(f"📥 Received verify_otp request. Content-Type: {request.content_type}")
        data = request.get_json(silent=True) or {}
        phone_raw = data.get("phone")
        otp_input = data.get("otp")
        fcm_token = data.get("fcm_token")

        if not phone_raw or not otp_input:
            print("⚠️ Missing phone or OTP in request")
            return jsonify({"success": False, "message": "Phone and OTP required"}), 400

        phone = normalize_eth_phone(phone_raw)
        print(f"DEBUG: Verifying phone={phone} (normalized from {phone_raw}) with OTP {otp_input}")

        record = otps_collection.find_one({"phone": phone})
        if not record:
            return jsonify({"success": False, "message": "No OTP request found for this number"}), 404
        
        # 2. Fix Datetime Comparison (Aware vs Naive)
        now_utc = datetime.now(timezone.utc)
        db_expires_at = record["expires_at"]
        
        # Force MongoDB time to be UTC-Aware
        if db_expires_at.tzinfo is None:
            db_expires_at = db_expires_at.replace(tzinfo=timezone.utc)

        if now_utc > db_expires_at:
            print(f"⚠️ OTP Expired for {phone}")
            return jsonify({"success": False, "message": "OTP expired"}), 400
            
        if str(record["otp"]) != str(otp_input):
            return jsonify({"success": False, "message": "Invalid OTP code"}), 400

        # 3. Fetch Driver
        driver = drivers_collection.find_one({"phone": phone})
        if not driver:
            print(f"❌ Driver not found in DB for phone: {phone}")
            return jsonify({"success": False, "message": "Driver not registered"}), 404

        # 4. Background FCM Task (Use Socket.IO's task runner for stability)
        if fcm_token:
            def bg_fcm():
                try:
                    # Logic to update token and send welcome push
                    drivers_collection.update_one({"phone": phone}, {"$set": {"fcm_token": fcm_token}})
                    send_fcm_push_safe(fcm_token, "✅ Login Successful", "Welcome back to Tolo!")
                except Exception as e:
                    print(f"Non-critical Background FCM Error: {e}")
            socketio.start_background_task(bg_fcm)

        # Clean up used OTP code
        otps_collection.delete_one({"_id": record["_id"]})

        data_to_return = {
            "success": True,
            "driver": {
                "mongodb_id": str(driver["_id"]),
                "driver_type": driver.get("driver_type", "official"),
                "name": driver.get("name"),
                "phone": driver.get("phone"),
                "vehicle_plate": driver.get("vehicle_plate"),
                "fcm_token": fcm_token or driver.get("fcm_token")
            }
        }
        print(f"✅ Successful login for: {driver.get('name')}. Sending response.")
        return jsonify(data_to_return)

    except Exception as e:
        print(f"🔥 CRITICAL: verify_otp crashed: {str(e)}")
        return jsonify({"success": False, "message": "Internal Server Error"}), 500
#UPDATE TOKEN
@app.post("/api/driver/update-token")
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

#STATUS SYNC 
@app.post("/api/driver/<driver_id>/status")
def update_driver_status(driver_id):
    data = request.json
    is_online = data.get("is_online", False)

    try:
        drivers_collection.update_one(
            {"_id": ObjectId(driver_id)},
            {"$set": {"is_online": is_online}}
        )

        try:
            requests.post(f"{NODE_BACKEND_URL}/api/internal/driver-status-sync", json={
                "driver_id": driver_id,
                "is_online": is_online
            }, headers={"x-internal-key": INTERNAL_KEY}, timeout=3)
        except Exception as e:
            print(f"⚠️ Failed to notify Dashboard Backend: {e}")

        return jsonify({"success": True, "is_online": is_online})
    except Exception as e:
        print(f"❌ Status Update Error: {e}")
        return jsonify({"success": False, "error": str(e)}), 500

# INTERNAL NOTIFY 
@app.post("/api/internal/notify_driver")
@require_internal_key
def internal_notify_driver():
    data = request.json
    driver_id = str(data.get("driver_id", "")).strip()
    delivery_id = str(data.get("delivery_id", "")).strip()
    
    print(f"📡 Python received request for Order: {delivery_id}")

    try:
        delivery = ordersCol.find_one({"_id": ObjectId(delivery_id)}) or ordersCol.find_one({"_id": delivery_id})
    except:
        delivery = ordersCol.find_one({"_id": delivery_id})

    if not delivery:
        print(f"❌ Order {delivery_id} not found.")
        return jsonify({"success": False, "message": "Order not found"}), 404

    def serialize_mongo(obj):
        if isinstance(obj, list): return [serialize_mongo(item) for item in obj]
        if isinstance(obj, dict): return {k: serialize_mongo(v) for k, v in obj.items()}
        if isinstance(obj, datetime): return obj.isoformat()
        if isinstance(obj, ObjectId): return str(obj)
        return obj

    cleaned_delivery = serialize_mongo(delivery)

    # 1. Fast Socket Emit (Critical Path)
    try:
        socketio.emit("new_delivery", cleaned_delivery, room=str(driver_id))
        print(f"🚀 Socket emitted for Driver {driver_id}")
    except Exception as e:
        print(f"❌ Socket emission failed: {e}")

    # 2. Async FCM (Background Task)
    def send_fcm_background(d_id, d_obj):
        try:
            driver = drivers_collection.find_one({"_id": ObjectId(d_id)}) or drivers_collection.find_one({"_id": d_id})
            if driver and driver.get("fcm_token"):
                send_fcm_push_safe(driver["fcm_token"], "New Request! 📦", f"Pickup: {d_obj.get('pickup', '')}", {"orderId": str(delivery_id), "type": "NEW_ORDER"})
            else:
                print(f"⚠️ FCM push skipped: No token for driver {d_id}")
        except Exception as e:
            print(f"❌ Background FCM failed: {e}")

    
    gevent.spawn(send_fcm_background, driver_id, delivery)

    return jsonify({"success": True})

@app.post("/api/internal/notify_all_drivers")
@require_internal_key
def internal_notify_all_drivers():
    data = request.json
    delivery_id = str(data.get("delivery_id", "")).strip()
    
    print(f"📡 Python broadcasting Order: {delivery_id} to all drivers")

    try:
        delivery = ordersCol.find_one({"_id": ObjectId(delivery_id)}) or ordersCol.find_one({"_id": delivery_id})
    except:
        delivery = ordersCol.find_one({"_id": delivery_id})

    if not delivery:
        return jsonify({"success": False, "message": "Order not found"}), 404

    def serialize_mongo(obj):
        if isinstance(obj, list): 
            return [serialize_mongo(item) for item in obj]
        if isinstance(obj, dict): 
            return {k: serialize_mongo(v) for k, v in obj.items()}
        if isinstance(obj, datetime): 
            return obj.isoformat()
        if isinstance(obj, ObjectId): 
            return str(obj)
        return obj

    cleaned_delivery = serialize_mongo(delivery)

    # 1. Socket Broadcast to all (Global)
    socketio.emit("new_delivery", cleaned_delivery)

    # 2. Notify only online & working drivers via FCM
    online_drivers = list(drivers_collection.find({
        "is_online": True,
        "is_working_today": True,
        "fcm_token": {"$exists": True, "$ne": None}
    }))

    def broadcast_fcm(drivers, d_obj):
        for driver in drivers:
            try:
                send_fcm_push_safe(
                    driver["fcm_token"], 
                    "New Public Order! 📦", 
                    f"Pickup: {d_obj.get('pickup', '')}", 
                    {"orderId": str(delivery_id), "type": "NEW_ORDER"}
                )
            except Exception as e:
                print(f"❌ FCM failed for driver {driver.get('_id')}: {e}")

    gevent.spawn(broadcast_fcm, online_drivers, delivery)

    return jsonify({"success": True, "notified_count": len(online_drivers)})

# ----------------------- INTERNAL SYNC -----------------------
@app.post("/api/internal/sync_order")
@require_internal_key
def internal_sync_order():
    """
    Called by Node.js backend when an order is updated (e.g. reassigned).
    Broadcasts 'order_status_updated' to all driver apps to trigger a refresh.
    """
    data = request.json
    order_id = data.get("order_id")
    if not order_id:
        return jsonify({"success": False, "message": "order_id required"}), 400

    socketio.emit('order_status_updated', {"order_id": str(order_id)})
    print(f"📡 Sync: Broadcasted status update for order {order_id}")
    return jsonify({"success": True})

# ----------------------- ACCEPT ORDER -----------------------
@app.post("/api/orders/<order_id>/accept")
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
                "status": {"$in": ["new", "pending", "assigned"]}
            },
            {"$set": {"status": "accepted", "assigned_driver_id": driver_id, "accepted_at": forced_now}}
        )

        if update_result.matched_count > 0:
            sync_data = {
                "_id": str(order_id),
                "order_id": str(order_id),
                "assigned_driver_id": driver_id,
                "status": "accepted",
                "accepted_at": forced_now.isoformat()
            }
            socketio.emit('order_status_updated', sync_data)
            try:
                requests.post(f"{NODE_BACKEND_URL}/api/internal/status-sync", json=sync_data, headers={"x-internal-key": INTERNAL_KEY}, timeout=2)
            except Exception as e:
                print(f"Sync to Node failed: {e}")

            return jsonify({"success": True})

        return jsonify({"success": False, "message": "Order already taken or not found"}), 400
    except Exception as e:
        print(f"Accept Order Error: {e}")
        return jsonify({"success": False, "error": str(e)}), 500

# ----------------------- PICKUP ORDER -----------------------
@app.post("/api/orders/<order_id>/pickup")
def pickup_order(order_id):
    try:
        order = ordersCol.find_one({"_id": ObjectId(order_id)})
        if not order:
            return jsonify({"success": False, "message": "Order not found"}), 404

        ordersCol.update_one({"_id": ObjectId(order_id)}, {"$set": {"status": "picked_up", "picked_up_at": get_forced_local_time()}})
        sync_data = {"order_id": str(order_id), "status": "picked_up"}

        socketio.emit('order_status_updated', sync_data)
        try:
            requests.post(f"{NODE_BACKEND_URL}/api/internal/status-sync", json=sync_data, headers={"x-internal-key": INTERNAL_KEY}, timeout=2)
        except Exception as e:
            print(f"Sync to Node failed: {e}")

        return jsonify({"success": True})
    except Exception as e:
        print(f"Error in pickup_order: {e}")
        return jsonify({"success": False, "error": str(e)}), 500

# ----------------------- COMPLETE ORDER -----------------------
@app.post("/api/orders/<order_id>/complete")
def complete_order(order_id):
    try:
        forced_now = get_forced_local_time()
        order = ordersCol.find_one({"_id": ObjectId(order_id)})
        if not order:
            return jsonify({"success": False, "message": "Order not found"}), 404

        ordersCol.update_one({"_id": ObjectId(order_id)}, {"$set": {"status": "delivered", "completed_at": forced_now}})
        sync_data = {"order_id": str(order_id), "status": "delivered", "completed_at": forced_now.isoformat()}

        socketio.emit('order_status_updated', sync_data)
        try:
            requests.post(f"{NODE_BACKEND_URL}/api/internal/status-sync", json=sync_data, headers={"x-internal-key": INTERNAL_KEY}, timeout=2)
        except Exception as e:
            print(f"Sync to Node failed: {e}")

        # Deduct 15% commission from driver wallet (outsource & walkman only)
        try:
            price = float(order.get("price") or 0)
            driver_id = order.get("assigned_driver_id")
            if price > 0 and driver_id:
                driver_doc = drivers_collection.find_one({"_id": ObjectId(driver_id)})
                raw_type = (driver_doc.get("driver_type", "official") if driver_doc else "official") or "official"
                dt_clean = str(raw_type).lower().replace("_", " ").strip()
                if dt_clean in ("outsource", "out source", "walkman", "walk man"):
                    deduction = round(price * 0.15, 2)
                    updated_order = ordersCol.find_one_and_update(
                        {"_id": ObjectId(order_id), "commission_deducted": {"$ne": True}},
                        {"$set": {
                            "commission_deducted": True,
                            "commission_amount": deduction,
                            "commission_deducted_at": forced_now
                        }}
                    )
                    if updated_order and updated_order.get("commission_deducted") is not True:
                        requests.post(
                            f"{NODE_BACKEND_URL}/api/drivers/wallet/update",
                            json={"driver_id": str(driver_id), "amount": -deduction},
                            headers={"x-internal-key": INTERNAL_KEY},
                            timeout=3
                        )
                        print(f"💸 Deducted {deduction} ETB (15% of {price}) from driver {driver_id} [{raw_type}]")
                    else:
                        print(f"ℹ️ Wallet deduction already processed for order {order_id}")
                else:
                    print(f"ℹ️ Skipped wallet deduction for non-wallet driver {driver_id} [{raw_type}]")
        except Exception as e:
            print(f"⚠️ Wallet deduction failed: {e}")

        return jsonify({"success": True})
    except Exception as e:
        print(f"Error in complete_order: {e}")
        return jsonify({"success": False, "error": str(e)}), 500

# ----------------------- REJECT ORDER -----------------------
@app.post("/api/orders/<order_id>/reject")
def reject_order(order_id):
    try:
        forced_now = get_forced_local_time()
        order = ordersCol.find_one({"_id": ObjectId(order_id)})
        if not order:
            return jsonify({"success": False, "message": "Order not found"}), 404

        driver_id = request.headers.get("x-driver-id") or (request.json or {}).get("driver_id")
        driver_name = "Unknown Driver"
        if driver_id and ObjectId.is_valid(driver_id):
            driver_doc = drivers_collection.find_one({"_id": ObjectId(driver_id)})
            if driver_doc:
                driver_name = driver_doc.get("name", "Unknown Driver")

        is_broadcast = bool(order.get("broadcast_driver_ids"))

        if is_broadcast:
            rejection_entry = {
                "driver_id": str(driver_id) if driver_id else "unknown",
                "driver_name": driver_name,
                "rejected_at": forced_now
            }
            ordersCol.update_one(
                {"_id": ObjectId(order_id)},
                {
                    "$addToSet": {"rejected_driver_ids": str(driver_id)} if driver_id else {},
                    "$push": {"rejected_by_drivers": rejection_entry}
                }
            )
            updated_order = ordersCol.find_one({"_id": ObjectId(order_id)})
            rejected_by_list = json.loads(json.dumps(updated_order.get("rejected_by_drivers", []), default=str))
            rejected_ids_list = updated_order.get("rejected_driver_ids", [])

            sync_data = {
                "order_id": str(order_id),
                "status": order.get("status", "pending"),
                "rejected_by_drivers": rejected_by_list,
                "rejected_driver_ids": rejected_ids_list
            }
        else:
            rejection_entry = {
                "driver_id": str(driver_id) if driver_id else "unknown",
                "driver_name": driver_name,
                "rejected_at": forced_now
            }
            ordersCol.update_one(
                {"_id": ObjectId(order_id)}, 
                {"$set": {
                    "status": "rejected", 
                    "rejected_at": forced_now,
                    "assigned_driver_id": None,
                    "rejected_driver_ids": [str(driver_id)] if driver_id else [],
                    "rejected_by_drivers": [rejection_entry]
                }}
            )
            sync_data = {
                "order_id": str(order_id),
                "status": "rejected",
                "rejected_at": forced_now.isoformat(),
                "assigned_driver_id": None,
                "rejected_driver_ids": [str(driver_id)] if driver_id else [],
                "rejected_by_drivers": [json.loads(json.dumps(rejection_entry, default=str))]
            }

        socketio.emit('order_status_updated', sync_data)
        try:
            requests.post(f"{NODE_BACKEND_URL}/api/internal/status-sync", json=sync_data, headers={"x-internal-key": INTERNAL_KEY}, timeout=2)
        except Exception as e:
            print(f"Sync to Node failed: {e}")

        if is_broadcast:
            try:
                requests.post(f"{NODE_BACKEND_URL}/api/internal/broadcast_nearby", json={"delivery_id": str(order_id)}, headers={"x-internal-key": INTERNAL_KEY}, timeout=2)
            except Exception as e:
                print(f"Re-broadcast trigger failed: {e}")

        return jsonify({"success": True})
    except Exception as e:
        print(f"Error in reject_order: {e}")
        return jsonify({"success": False, "error": str(e)}), 500


# ----------------------- UPDATE DRIVER BALANCE -----------------------
@app.post("/api/driver/<driver_mongo_id>/update_balance")
def update_driver_balance(driver_mongo_id):
    try:
        data = request.json
        new_balance = data.get("balance")
        if new_balance is None:
            return jsonify({"success": False, "message": "New balance required"}), 400

        result = drivers_collection.update_one({"_id": ObjectId(driver_mongo_id)}, {"$set": {"balance": float(new_balance)}})
        if result.matched_count == 0:
            return jsonify({"success": False, "message": "Driver not found"}), 404

        print(f"💰 Driver {driver_mongo_id} balance updated to: {new_balance}")
        return jsonify({"success": True, "message": "Balance updated"})
    except Exception as e:
        print(f"❌ Error updating balance: {e}")
        return jsonify({"success": False, "error": str(e)}), 500

# ----------------------- SOCKET.IO -----------------------
# Track sid -> driver_id for disconnect handling
sid_to_driver = {}

@socketio.on('join_driver')
def handle_join_driver(data):
    driver_id = str(data.get('driver_id'))
    if driver_id:
        join_room(driver_id)
        sid_to_driver[request.sid] = driver_id
        print(f"📡 Socket: Driver {driver_id} joined room (sid={request.sid})")


@socketio.on('join_admin_room')
def handle_join_admin_room():
    join_room('admin_room')
    print("📡 Socket: Admin dashboard joined admin_room. Sending initial driver locations.")
    locations = get_all_driver_locations()
    socketio.emit('initial_locations', locations, room=request.sid)

@socketio.on('update_location')
def handle_update_location(data):
    driver_id = data.get('driver_id')
    lat = data.get('latitude')
    lng = data.get('longitude')
    print(f"📍 update_location received: driver={driver_id} lat={lat} lng={lng}")

    if driver_id and lat is not None and lng is not None:
        loc_data = save_driver_location(driver_id, lat, lng)
        
        # Broadcast to admin room (direct Python clients)
        socketio.emit('driver_location_update', {
            'driver_id': str(driver_id),
            'latitude': lat,
            'longitude': lng
        }, room='admin_room')

        # Publish to Redis — Node.js picks this up and broadcasts to dashboard
        if redis_client:
            try:
                redis_client.publish('driver_location', json.dumps({
                    'driver_id': str(driver_id),
                    'latitude': lat,
                    'longitude': lng,
                    'timestamp': loc_data['updated_at']
                }))
            except Exception as e:
                print(f"⚠️ Redis publish failed, falling back to HTTP: {e}")
                # Fallback to HTTP if Redis fails
                try:
                    requests.post(f"{NODE_BACKEND_URL}/api/internal/driver-location", json={
                        "driver_id": str(driver_id), "latitude": lat, "longitude": lng
                    }, timeout=2)
                except Exception:
                    pass
        else:
            # No Redis — use HTTP fallback
            try:
                requests.post(f"{NODE_BACKEND_URL}/api/internal/driver-location", json={
                    "driver_id": str(driver_id), "latitude": lat, "longitude": lng
                }, timeout=2)
            except Exception as e:
                print(f"⚠️ HTTP fallback failed: {e}")

@socketio.on('disconnect')
def handle_disconnect():
    driver_id = sid_to_driver.pop(request.sid, None)
    print(f"🔌 Socket: Client disconnected (sid={request.sid}, driver={driver_id})")

    # [REMOVED] Marking driver offline on disconnect causes issues with mobile backgrounding
    # if driver_id:
    #     try:
    #         drivers_collection.update_one(
    #             {"_id": ObjectId(driver_id)},
    #             {"$set": {"is_online": False}}
    #         )
    #         print(f"🔴 Driver {driver_id} marked offline on disconnect")
    #         NODE_BACKEND_URL = "https://backend-production-4394.up.railway.app"
    #         try:
    #             requests.post(f"{NODE_BACKEND_URL}/api/internal/driver-status-sync", json={
    #                 "driver_id": driver_id,
    #                 "is_online": False
    #             }, timeout=2)
    #         except Exception as e:
    #             print(f"⚠️ Failed to notify dashboard of offline status: {e}")
    #     except Exception as e:
    #         print(f"⚠️ Failed to mark driver offline: {e}")

# ----------------------- RUN -----------------------
if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8080))
    socketio.run(app, host="0.0.0.0", port=port, debug=False)