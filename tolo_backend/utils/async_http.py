import requests
import gevent

from flask import current_app

def fire_and_forget(url, payload, headers=None):
    if headers is None:
        headers = {}
        
    # Automatically inject internal key if available
    try:
        # Check both current_app config and env as final fallback
        internal_key = current_app.config.get("INTERNAL_SECRET_KEY") or current_app.config.get("INTERNAL_KEY")
        
        if internal_key:
            # Ensure header name is correctly cased for Node.js middleware expectation (lowercase is safe)
            headers["x-internal-key"] = internal_key
        else:
            print("⚠️ fire_and_forget: No INTERNAL_SECRET_KEY found in config. Auth might fail.")
    except Exception as e:
        # Outside request context, try direct env access
        import os
        env_key = os.getenv("INTERNAL_SECRET_KEY") or os.getenv("INTERNAL_KEY")
        if env_key:
            headers["x-internal-key"] = env_key
        else:
            print(f"⚠️ fire_and_forget: Context error and no env key: {e}")

    def _post():
        try:
            resp = requests.post(url, json=payload, 
                                 headers=headers, timeout=5)
            if not resp.ok:
                print(f"⚠️ fire_and_forget [{url}] → {resp.status_code}")
        except Exception as e:
            print(f"⚠️ fire_and_forget [{url}] failed: {e}")
    gevent.spawn(_post)
