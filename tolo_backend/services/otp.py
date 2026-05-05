import random
import requests
from flask import current_app
from datetime import datetime, timedelta, timezone
from tolo_backend.extensions import otps_collection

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

def send_otp(phone):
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
            "from": current_app.config["AFRO_SENDER_ID"],
            "sender": "Tolo ET",
            "to": phone,
            "message": f"Your Tolo Delivery OTP is: {otp}",
            "callback": ""
        }
        headers = {"Authorization": f"Bearer {current_app.config['AFRO_MESSAGE_API_KEY']}"}
        # Note: Keeping requests.get for SMS as per original code, but could be fire_and_forget if needed.
        # User said "Replace EVERY requests.post()". This is a GET.
        resp = requests.get(url, params=params, headers=headers, timeout=10)
        resp.raise_for_status()
        return True, otp
    except Exception as e:
        print("AfroMessage GET SMS Error:", e)
        return False, None

def verify_otp(phone, otp_input):
    record = otps_collection.find_one({"phone": phone})
    if not record:
        return False, "No OTP request found for this number"
    
    now_utc = datetime.now(timezone.utc)
    db_expires_at = record["expires_at"]
    
    if db_expires_at.tzinfo is None:
        db_expires_at = db_expires_at.replace(tzinfo=timezone.utc)

    if now_utc > db_expires_at:
        return False, "OTP expired"
        
    if str(record["otp"]) != str(otp_input):
        return False, "Invalid OTP code"
    
    # Clean up used OTP code
    otps_collection.delete_one({"_id": record["_id"]})
    return True, "Verified"
