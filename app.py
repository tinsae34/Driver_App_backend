from gevent import monkey
monkey.patch_all()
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
from exponent_server_sdk import PushClient, PushMessage
import firebase_admin
from firebase_admin import credentials, messaging


# ----------------------- CONFIG -----------------------

load_dotenv()

AFRO_MESSAGE_API_KEY = os.getenv("AFRO_MESSAGE_API_KEY")
SENDER_ID = os.getenv("AFRO_SENDER_ID")
MONGO_URI = os.getenv("MONGO_URI")
DB_NAME = os.getenv("MONGO_DB_NAME", "drivers")


cred = credentials.Certificate("firebase-key1.json")
firebase_admin.initialize_app(cred)


# ----------------------- APP INIT -----------------------
app = Flask(__name__)
CORS(app)
socketio = SocketIO(app, cors_allowed_origins="*", async_mode='gevent')

client = MongoClient(MONGO_URI)


db_orders = client["tolo_delivery"]
ordersCol = db_orders["deliveries"] 

db_drivers = client["drivers"]
drivers_collection = db_drivers["drivers"]
otps_collection = db_drivers["otps"]

push_client = PushClient()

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
        return jsonify({"success": False, "error": str(e)}), 500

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

@app.post("/api/driver/verify_otp")
def verify_otp():
    data = request.json
    phone_raw = data.get("phone")
    otp_input = data.get("otp")
    fcm_token = data.get("fcm_token")

    if not phone_raw or not otp_input:
        return jsonify({"success": False, "message": "Phone and OTP required"}), 400

    phone = normalize_eth_phone(phone_raw)
    
    # 1. Check OTP record
    record = otps_collection.find_one({"phone": phone})
    if not record:
        return jsonify({"success": False, "message": "OTP not found"}), 404

    # 2. Validation Logic
    if datetime.utcnow() > record["expires_at"]:
        return jsonify({"success": False, "message": "OTP expired"}), 400

    if str(record["otp"]) != str(otp_input):
        return jsonify({"success": False, "message": "Invalid OTP"}), 400

    # 3. Update Driver & Sync Token (Single Step)
    update_data = {}
    if fcm_token:
        update_data["fcm_token"] = fcm_token

    driver = drivers_collection.find_one_and_update(
        {"phone": phone},
        {"$set": update_data},
        return_document=True # Returns the updated document
    )

    if not driver:
        return jsonify({"success": False, "message": "Driver not found"}), 404

    # 4. Cleanup: Delete used OTP
    otps_collection.delete_one({"_id": record["_id"]})

    # 5. Response
    return jsonify({
        "success": True,
        "driver": {
            "mongodb_id": str(driver["_id"]),
            "name": driver.get("name"),
            "phone": driver.get("phone"),
            "vehicle_plate": driver.get("vehicle_plate"),
            "fcm_token": driver.get("fcm_token")
        }
    })
    
from firebase_admin import messaging

from firebase_admin import messaging

def send_fcm_push(token, title, body, data=None):
    if not token: 
        return
    
    try:
        # 1. Prepare Data Payload
        # All values must be strings. 
        # We add 'category' here because Expo looks at the DATA payload 
        # to trigger the 'ACCEPT/DECLINE' buttons.
        fcm_data = {str(k): str(v) for k, v in data.items()} if data else {}
        fcm_data["category"] = "incoming_delivery" 

        # 2. Build the Message
        message = messaging.Message(
            token=token,
            # Top-level notification for basic banner display
            notification=messaging.Notification(
                title=title,
                body=body
            ),
            data=fcm_data,
            android=messaging.AndroidConfig(
                priority='high', # Priority 1: High for background delivery
                ttl=0,           # Priority 2: 0 = Deliver immediately
                notification=messaging.AndroidNotification(
                    channel_id='high_priority_orders', # Matches React Native channel
                    priority='max',                    # Priority 3: Max for Heads-up UI
                    default_sound=True,
                    sticky=True,
                    visibility='public',
                    # click_action helps Android route the tap to your category logic
                    click_action='incoming_delivery'
                ),
            ),
            # iOS specific configuration (Optional but recommended)
            apns=messaging.APNSConfig(
                payload=messaging.APNSPayload(
                    aps=messaging.Aps(
                        category='incoming_delivery',
                        sound='default',
                        content_available=True
                    )
                )
            )
        )

        # 3. Send the message
        response = messaging.send(message)
        print(f"🚀 FCM Push sent successfully: {response}")

    # --- ERROR HANDLING (Specific to General) ---
    
    # 1. Token is no longer valid (app uninstalled/token rotated)
    except messaging.UnregisteredError:
        print(f"⚠️ Token expired/uninstalled. Cleaning up DB...")
        # Replace 'drivers_collection' with your actual DB variable
        # drivers_collection.update_one({"fcm_token": token}, {"$unset": {"fcm_token": ""}})

    # 2. Token belongs to a different Firebase project
    except messaging.SenderIdMismatchError:
        print(f"❌ Project mismatch. Token invalid for this Sender ID.")
        # drivers_collection.update_one({"fcm_token": token}, {"$unset": {"fcm_token": ""}})

    # 3. All other Firebase/Network errors
    except Exception as e:
        print(f"❌ General FCM Push error: {e}")

# ----------------------- PUSH TOKEN UPDATE -----------------------

@app.post("/api/driver/update-token")
def update_push_token():
    try:
        data = request.json
        driver_id = data.get("driver_id")
        fcm_token = data.get("fcm_token")

        if not driver_id or not fcm_token:
            return jsonify({"success": False, "message": "Missing info"}), 400

        result = drivers_collection.update_one(
            {"_id": ObjectId(driver_id)},
            {"$set": {"fcm_token": fcm_token}}
        )

        if result.matched_count == 0:
            return jsonify({"success": False, "message": "Driver not found"}), 404

        return jsonify({"success": True, "message": "Push token updated"})
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500

from bson.objectid import ObjectId

from datetime import datetime
from bson import ObjectId

@app.post("/api/internal/notify_driver")
def internal_notify_driver():
    data = request.json
    driver_id = str(data.get("driver_id", "")).strip() 
    delivery_id = str(data.get("delivery_id", "")).strip()
    
    print(f"📡 Python received request for Order: {delivery_id}")

    # 1. Search for the order
    delivery = None
    try:
        delivery = ordersCol.find_one({"_id": ObjectId(delivery_id)})
        if not delivery:
            delivery = ordersCol.find_one({"_id": delivery_id})
    except:
        delivery = ordersCol.find_one({"_id": delivery_id})

    if not delivery:
        print(f"❌ Order {delivery_id} not found.")
        return jsonify({"success": False, "message": "Order not found"}), 404

    # 2. Serialize for JSON transmission
    def serialize_mongo(obj):
        if isinstance(obj, list): return [serialize_mongo(item) for item in obj]
        if isinstance(obj, dict): return {k: serialize_mongo(v) for k, v in obj.items()}
        if isinstance(obj, datetime): return obj.isoformat()
        if isinstance(obj, ObjectId): return str(obj)
        return obj

    cleaned_delivery = serialize_mongo(delivery)

   # 2. Fetch Driver for FCM Token
    try:
        driver = drivers_collection.find_one({"_id": ObjectId(driver_id)})
    except:
        driver = drivers_collection.find_one({"_id": driver_id})
    
    # 3. Trigger Firebase Push
    if driver and driver.get("fcm_token"):
        token = driver["fcm_token"]
        
        # Prepare a flat dictionary for FCM (Firebase only likes strings in the data payload)
        push_data = {
            "orderId": str(delivery_id),
            "_id": str(delivery_id),
            "pickup": str(delivery.get('pickup', '')),
            "dropoff": str(delivery.get('dropoff', '')),
            "price": str(delivery.get('price', '')),
            "item_description": str(delivery.get('item_description', '')),
            "type": "NEW_ORDER" # Help the app identify what kind of push this is
        }
    
        send_fcm_push(
            token=token,
            title="New Request! 📦",
            body=f"From: {push_data['pickup']}",
            data=push_data 
        )
    else:
        print(f"⚠️ FCM push skipped: No token for driver {driver_id}")
    # -------------------------------

    # 4. Emit via Socket.io
    try:
        print(f"📡 Attempting emit to room: {driver_id}")
        # Targeted to driver
        socketio.emit("new_delivery", cleaned_delivery, room=driver_id)
         
        
        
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

def get_forced_local_time():
    addis_tz = pytz.timezone('Africa/Addis_Ababa')
    now_addis = datetime.now(addis_tz)
    
  
    return now_addis.replace(tzinfo=None)

# ----------------------- ACCEPT ORDER -----------------------
@app.post("/api/orders/<order_id>/accept")
def accept_order(order_id):
    try:
        data = request.json
        driver_id = data.get("driver_id")

        # VALIDATION: Check if order_id is a valid MongoDB ObjectId
        if not ObjectId.is_valid(order_id):
            print(f"⚠️ Blocked invalid Accept attempt: {order_id}")
            return jsonify({"success": False, "message": "Invalid Order ID format"}), 400

        forced_now = get_forced_local_time()

        update_result = ordersCol.update_one(
            {"_id": ObjectId(order_id)},
            {
                "$set": {
                    "status": "accepted",
                    "assigned_driver_id": driver_id,
                    "accepted_at": forced_now 
                }
            }
        )

        if update_result.modified_count > 0:
            socketio.emit('order_status_updated', {
                "_id": str(order_id), # Consistent with React Native side
                "order_id": str(order_id),
                "assigned_driver_id": driver_id, 
                "status": "accepted",
                "accepted_at": forced_now.isoformat() 
            })
            return jsonify({"success": True})
            
        return jsonify({"success": False, "message": "Order already taken or not found"}), 400
    except Exception as e:
        print(f"Accept Order Error: {e}")
        return jsonify({"success": False, "error": str(e)}), 500

# ----------------------- COMPLETE ORDER -----------------------
@app.post("/api/orders/<order_id>/complete")
def complete_order(order_id):
    try:
        forced_now = get_forced_local_time()
        order = ordersCol.find_one({"_id": ObjectId(order_id)})
        if not order:
            return jsonify({"success": False, "message": "Order not found"}), 404
        
        # Update DB
        ordersCol.update_one(
            {"_id": ObjectId(order_id)},
            {"$set": {"status": "delivered", "completed_at": forced_now}}
        )

        sync_data = {
            "order_id": str(order_id),
            "status": "delivered",
            "completed_at": forced_now.isoformat()
        }

        # Local Socket Emit
        socketio.emit('order_status_updated', sync_data)

        # Sync to Node.js
        try:
            requests.post(
                "https://backend-production-4394.up.railway.app/api/status-sync", 
                json=sync_data, 
                timeout=2
            )
        except Exception as e:
            print(f"Sync to Node failed: {e}")

        return jsonify({"success": True})
        
    except Exception as e:
        print(f"Error in complete_order: {e}")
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



@socketio.on('join_driver')
def handle_join_driver(data):
    driver_id = data.get('driver_id')
    if driver_id:
        join_room(driver_id)
        print(f"📡 Socket: Driver {driver_id} joined their private room.")
    else:
        print("⚠️ Socket: Join attempt failed - no driver_id provided.")

@socketio.on('disconnect')
def handle_disconnect():
    print("🔌 Socket: A driver disconnected.")
    
        
# ----------------------- RUN -----------------------
if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8080))
    socketio.run(app, host="0.0.0.0", port=port, debug=False)






































