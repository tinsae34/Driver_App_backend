import requests
import gevent

from flask import current_app

def fire_and_forget(url, payload, headers=None, retries=1):
    if headers is None:
        headers = {}
        
    # Automatically inject internal key if available
    try:
        internal_key = current_app.config.get("INTERNAL_SECRET_KEY")
    except:
        import os
        internal_key = os.getenv("INTERNAL_SECRET_KEY", "tolo_internal_secret_2024")

    if internal_key and "x-internal-key" not in {k.lower() for k in headers.keys()}:
        headers["x-internal-key"] = internal_key

    def _post():
        try:
            print(f"🚀 fire_and_forget: POST {url}")
            print(f"   Payload: {payload}")
            print(f"   Headers: {list(headers.keys())}")
            resp = requests.post(url, json=payload, 
                                 headers=headers, timeout=5)
            if resp.ok:
                print(f"✅ fire_and_forget [{url}] → {resp.status_code}: SUCCESS")
            else:
                print(f"⚠️ fire_and_forget [{url}] → {resp.status_code}: {resp.text}")
        except Exception as e:
            print(f"❌ fire_and_forget [{url}] failed: {e}")
    gevent.spawn(_post)
