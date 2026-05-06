from firebase_admin import messaging
from tolo_backend.extensions import drivers_collection

def send_fcm_push_safe(fcm_token, title, body, data=None):
    if not fcm_token:
        print("⚠️ No FCM token provided, skipping push.")
        return False
    try:
        payload_data = {
            "title": str(title),
            "body": str(body),
        }
        if data:
            for k, v in data.items():
                payload_data[k] = str(v)

        message = messaging.Message(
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
    if not fcm_token: 
        return
    try:
        drivers_collection.update_one(driver_filter, {"$set": {"fcm_token": fcm_token}})
        send_fcm_push_safe(fcm_token, "✅ Login Successful", "Welcome back to Tolo Delivery!")
    except Exception as e:
        print(f"❌ Error saving token: {e}")
