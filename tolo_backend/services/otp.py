import random
import requests
from flask import current_app
from datetime import datetime, timedelta, timezone
from tolo_backend.extensions import otps_collection

def normalize_eth_phone(phone: str):
    if not phone:
        return None
    
    phone = phone.strip()
    print(f"🔧 normalize_eth_phone input: '{phone}'")
    
    if phone.startswith("09"):
        result = "+251" + phone[1:]
    elif phone.startswith("9"):
        result = "+251" + phone
    elif phone.startswith("+251"):
        result = phone
    else:
        print(f"⚠️ Phone normalization failed - unrecognized format: {phone}")
        return None
    
    print(f"✅ normalize_eth_phone output: '{result}'")
    return result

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
        resp = requests.get(url, params=params, headers=headers, timeout=10)
        resp.raise_for_status()
        return True, otp
    except Exception as e:
        error_msg = f"SMS service error: {str(e)}"
        print(f"❌ AfroMessage API Error: {error_msg}")
        return False, error_msg

def verify_otp(phone, otp_input):
    print(f"🔍 verify_otp called: phone={phone}, otp_input={otp_input}")
    
    record = otps_collection.find_one({"phone": phone})
    if not record:
        print(f"❌ No OTP record found for phone: {phone}")
        return False, "No OTP request found for this number"
    
    print(f"✅ OTP record found: stored_otp={record.get('otp')}, expires_at={record.get('expires_at')}")
    
    now_utc = datetime.now(timezone.utc)
    db_expires_at = record["expires_at"]
    
    if db_expires_at.tzinfo is None:
        db_expires_at = db_expires_at.replace(tzinfo=timezone.utc)

    if now_utc > db_expires_at:
        print(f"⏰ OTP expired: now={now_utc}, expires={db_expires_at}")
        return False, "OTP expired"
    
    stored_otp = str(record["otp"])
    input_otp = str(otp_input)
    
    print(f"🔐 Comparing OTPs: stored='{stored_otp}' vs input='{input_otp}' (match={stored_otp == input_otp})")
    
    if stored_otp != input_otp:
        print(f"❌ OTP mismatch!")
        return False, "Invalid OTP code"
    
    otps_collection.delete_one({"_id": record["_id"]})
    print(f"✅ OTP verified successfully, record deleted")
    return True, "Verified"
