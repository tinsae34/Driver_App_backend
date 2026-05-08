import requests
import gevent

from flask import current_app

def fire_and_forget(url, payload, headers=None):
    if headers is None:
        headers = {}
        
    # Automatically inject internal key if available
    try:
        internal_key = current_app.config.get("INTERNAL_SECRET_KEY")
        if internal_key:
            if "x-internal-key" not in {k.lower() for k in headers.keys()}:
                headers["x-internal-key"] = internal_key
        else:
            print(f"⚠️ fire_and_forget [{url}]: INTERNAL_SECRET_KEY not set — request will be rejected by Node.js (403)")
    except Exception:
        pass # Not in request context

    def _post():
        try:
            resp = requests.post(url, json=payload, 
                                 headers=headers, timeout=5)
            if resp.ok:
                print(f"✅ fire_and_forget [{url}] → {resp.status_code}")
            else:
                print(f"⚠️ fire_and_forget [{url}] → {resp.status_code}: {resp.text[:200]}")
        except Exception as e:
            print(f"⚠️ fire_and_forget [{url}] failed: {e}")
    gevent.spawn(_post)
