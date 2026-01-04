import eventlet
eventlet.monkey_patch()
from datetime import datetime, timedelta
import os
from flask import Flask, request, jsonify
from flask.cli import load_dotenv
from flask_cors import CORS
from flask_socketio import SocketIO, join_room
from pymongo import MongoClient
from bson.objectid import ObjectId
import random
import requests

# ----------------------- CONFIG -----------------------

load_dotenv()

AFRO_MESSAGE_API_KEY = os.getenv("AFRO_MESSAGE_API_KEY")
SENDER_ID = os.getenv("AFRO_SENDER_ID")
MONGO_URI = os.getenv("MONGO_URI");
DB_NAME = os.getenv("MONGO_DB_NAME", "drivers")

# ----------------------- APP INIT -----------------------
app = Flask(__name__)
CORS(app)
socketio = SocketIO(app, cors_allowed_origins="*")

client = MongoClient(MONGO_URI)

# Match your Node.js Logic
db_orders = client["tolo_delivery"]
ordersCol = db_orders["deliveries"]  # This is the 'ordersCol' you want to use

db_drivers = client["drivers"]
drivers_collection = db_drivers["drivers"]
otps_collection = db_drivers["otps"]

# ----------------------- DRIVER LOGIN BY ID -----------------------
@app.post("/api/driver/login")
def driver_login():
    data = request.json
    driver_id = data.get("driver_id")
    if not driver_id:
        return jsonify({"success": False, "message": "Driver ID required"}), 400

    driver = drivers_collection.find_one({"id": driver_id})
    if not driver:
        return jsonify({"success": False, "message": "Invalid driver ID"}), 404

    driver["_id"] = str(driver["_id"])
    return jsonify({
        "success": True,
        "driver": {
            "login_id": driver["id"],
            "mongodb_id": driver["_id"],
            "name": driver["name"],
            "phone": driver["phone"],
            "vehicle_plate": driver["vehicle_plate"]
        }
    })

# ----------------------- DRIVER DELIVERY STATS -----------------------
@app.get("/api/driver/<driver_mongo_id>/stats")
def driver_stats(driver_mongo_id):
    try:
        driver_oid = ObjectId(driver_mongo_id)
    except:
        return jsonify({"success": False, "message": "Invalid driver _id"}), 400

    driver = drivers_collection.find_one({"_id": driver_oid})
    if not driver:
        return jsonify({"success": False, "message": "Driver not found"}), 404

    today_start = datetime.utcnow().replace(hour=0, minute=0, second=0, microsecond=0)
    total_deliveries = ordersCol.count_documents({"assigned_driver_id": driver_mongo_id})
    today_deliveries = ordersCol.count_documents({
        "assigned_driver_id": driver_mongo_id,
        "timestamp": {"$gte": today_start}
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
        {
            "$set": {
                "assigned_driver_id": driver_id,
                "status": "assigned",
                "assigned_at": datetime.utcnow()
            }
        }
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
    return jsonify({"success": True, "deliveries": deliveries})

# ----------------------- SEND OTP -----------------------

# ----------------------- SEND OTP -----------------------
# ----------------------- HELPER -----------------------
def normalize_eth_phone(phone: str):
    """
    Normalize Ethiopian phone numbers to +251XXXXXXXXX format.
    """
    phone = phone.strip()
    if phone.startswith("09"):
        return "+251" + phone[1:]
    elif phone.startswith("9"):
        return "+251" + phone
    elif phone.startswith("+251"):
        return phone
    else:
        return None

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

    # Check if driver exists
    driver = drivers_collection.find_one({"phone": phone})
    if not driver:
        return jsonify({"success": False, "message": "Driver not found"}), 404

    # Generate OTP and expiry
    otp = str(random.randint(1000, 9999))
    expires_at = datetime.utcnow() + timedelta(minutes=5)

    otps_collection.update_one(
        {"phone": phone},
        {"$set": {"otp": otp, "expires_at": expires_at}},
        upsert=True
    )

    # Send OTP via AfroMessage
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
        print("AfroMessage GET SMS Error:", e, e.response.text if hasattr(e, "response") else "")
        return jsonify({"success": False, "message": "Failed to send OTP"}), 500

    print(f"OTP sent to {phone}: {otp}")  # Debug log
    return jsonify({"success": True, "message": "OTP sent", "phone": phone})

# ----------------------- VERIFY OTP -----------------------
@app.post("/api/driver/verify_otp")
def verify_otp():
    data = request.json
    phone_raw = data.get("phone")
    otp_input = data.get("otp")

    if not phone_raw or not otp_input:
        return jsonify({"success": False, "message": "Phone and OTP required"}), 400

    phone = normalize_eth_phone(phone_raw)
    if not phone:
        return jsonify({"success": False, "message": "Invalid Ethiopian number"}), 400

    record = otps_collection.find_one({"phone": phone})
    if not record:
        print(f"Verify OTP failed: no record for {phone}")
        return jsonify({"success": False, "message": "OTP not found"}), 404

    if datetime.utcnow() > record["expires_at"]:
        print(f"Verify OTP failed: OTP expired for {phone}")
        return jsonify({"success": False, "message": "OTP expired"}), 400

    if str(record["otp"]) != str(otp_input):
        print(f"Verify OTP failed: invalid OTP {otp_input} for {phone}")
        return jsonify({"success": False, "message": "Invalid OTP"}), 400

    driver = drivers_collection.find_one({"phone": phone})
    if not driver:
        return jsonify({"success": False, "message": "Driver not found"}), 404

    driver["_id"] = str(driver["_id"])
    print(f"OTP verified successfully for {phone}")
    return jsonify({
        "success": True,
        "driver": {
            "mongodb_id": driver["_id"],
            "name": driver["name"],
            "phone": driver["phone"],
            "vehicle_plate": driver["vehicle_plate"]
        }
    })
# Inside your Python main.py

from bson.objectid import ObjectId

from datetime import datetime
from bson import ObjectId

@app.post("/api/internal/notify_driver")
def internal_notify_driver():
    data = request.json
    # Convert to string and remove any hidden newlines or spaces
    driver_id = str(data.get("driver_id", "")).strip() 
    delivery_id = str(data.get("delivery_id", "")).strip()
    
    print(f"📡 Python received request for Order: {delivery_id}")

    # 1. Search for the order using orders_collection
    delivery = None
    try:
        # Try finding as ObjectId first
        delivery = ordersCol.find_one({"_id": ObjectId(delivery_id)})
        if not delivery:
            # Try finding as String
            delivery = ordersCol.find_one({"_id": delivery_id})
    except:
        delivery = ordersCol.find_one({"_id": delivery_id})

    if not delivery:
        print(f"❌ Order {delivery_id} not found in database.")
        return jsonify({"success": False, "message": "Order not found"}), 404

    # 2. 🔥 THE FIX: Recursive cleaning function
    def serialize_mongo(obj):
        if isinstance(obj, list):
            return [serialize_mongo(item) for item in obj]
        if isinstance(obj, dict):
            return {k: serialize_mongo(v) for k, v in obj.items()}
        if isinstance(obj, datetime):
            return obj.isoformat()  # Converts date to "2026-01-02T..."
        if isinstance(obj, ObjectId):
            return str(obj)         # Converts ObjectId to "6957..."
        return obj

    cleaned_delivery = serialize_mongo(delivery)

    target_room = str(driver_id).strip()

    # 3. Emit via Socket.io
    try:
        print(f"📡 Attempting emit to room: {driver_id}")
        
        # 1. Primary: Targeted to driver
        socketio.emit("new_delivery", cleaned_delivery, room=driver_id)
        
        # 2. Secondary: Broadcast to everyone (Keep this for 1 test to see if it works!)
        socketio.emit("new_delivery", cleaned_delivery) 
        
        print(f"🚀 SUCCESS: Data pushed to Socket Stack")
        return jsonify({"success": True})
    except Exception as e:
        print(f"❌ Socket Error: {e}")
        return jsonify({"success": False})
    
from bson import ObjectId

from datetime import datetime
import pytz
from bson import ObjectId
from flask import jsonify, request

# Helper for Ethiopia Time
def get_addis_time():
    return datetime.now(pytz.timezone('Africa/Addis_Ababa'))

# ----------------------- ACCEPT ORDER -----------------------
@app.post("/api/orders/<order_id>/accept")
def accept_order(order_id):
    try:
        data = request.json
        driver_id = data.get("driver_id")
        if not driver_id:
            return jsonify({"success": False, "message": "Driver ID is required"}), 400

        now_local = get_addis_time()

        update_result = ordersCol.update_one(
            {"_id": ObjectId(order_id), "status": {"$ne": "accepted"}}, # Atomic check
            {
                "$set": {
                    "status": "accepted",
                    "assigned_driver_id": driver_id,
                    "accepted_at": now_local
                }
            }
        )

        if update_result.modified_count > 0:
            # Emit live update so HistoryScreen knows to refresh
            socketio.emit('order_status_updated', {
                "assigned_driver_id": driver_id,
                "status": "accepted"
            })
            return jsonify({"success": True, "message": "Order accepted"})
        
        return jsonify({"success": False, "message": "Order already taken"}), 400

    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500

# ----------------------- COMPLETE ORDER -----------------------
@app.post("/api/orders/<order_id>/complete")
def complete_order(order_id):
    try:
        now_local = get_addis_time()
        
        # We need the driver_id to emit the socket specifically to them
        order = ordersCol.find_one({"_id": ObjectId(order_id)})
        if not order:
            return jsonify({"success": False, "message": "Order not found"}), 404

        update_result = ordersCol.update_one(
            {"_id": ObjectId(order_id)},
            {
                "$set": {
                    "status": "delivered",
                    "completed_at": now_local
                }
            }
        )

        if update_result.matched_count > 0:
            # ✅ Emit live update for History & Stats
            socketio.emit('order_status_updated', {
                "assigned_driver_id": order.get("assigned_driver_id"),
                "status": "delivered"
            })
            return jsonify({"success": True, "message": "Order completed"})

        return jsonify({"success": False, "message": "Failed to update"}), 500

    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500

# ----------------------- UPDATE DRIVER BALANCE -----------------------
@app.post("/api/driver/<driver_mongo_id>/update_balance")
def update_driver_balance(driver_mongo_id):
    try:
        data = request.json
        new_balance = data.get("balance")

        if new_balance is None:
            return jsonify({"success": False, "message": "New balance required"}), 400

        # Update the balance in the drivers collection
        result = drivers_collection.update_one(
            {"_id": ObjectId(driver_mongo_id)},
            {"$set": {"balance": float(new_balance)}}
        )

        if result.matched_count == 0:
            return jsonify({"success": False, "message": "Driver not found"}), 404

        print(f"💰 Driver {driver_mongo_id} balance updated to: {new_balance}")
        return jsonify({"success": True, "message": "Balance updated"})

    except Exception as e:
        print(f"❌ Error updating balance: {e}")
        return jsonify({"success": False, "error": str(e)}), 500
# ----------------------- RUN -----------------------
if __name__ == "__main__":
    # Get the port from Railway's environment variable (default to 8080 for safety)
    port = int(os.environ.get("PORT", 8080))
    
    # You MUST bind to 0.0.0.0 so the container can accept external traffic
    socketio.run(app, host="0.0.0.0", port=port, debug=False)






