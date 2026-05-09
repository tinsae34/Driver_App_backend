import requests
import gevent

from flask import current_app

def fire_and_forget(url, payload, headers=None):
    if headers is None:
        headers = {}
        
    # Automatically inject internal key if available
    internal_key = "tolo_internal_secret_2024" # Hardcoded for stability
    try:
        config_key = current_app.config.get("INTERNAL_SECRET_KEY")
        if config_key:
            internal_key = config_key
    except:
        pass

    if internal_key and "x-internal-key" not in {k.lower() for k in headers.keys()}:
        headers["x-internal-key"] = internal_key

    def _post():
        try:
            resp = requests.post(url, json=payload, 
                                 headers=headers, timeout=5)
            if not resp.ok:
                print(f"⚠️ fire_and_forget [{url}] → {resp.status_code}: {resp.text}")
        except Exception as e:
            print(f"⚠️ fire_and_forget [{url}] failed: {e}")
    gevent.spawn(_post)
