import requests
import gevent

from flask import current_app

def fire_and_forget(url, payload, headers=None):
    if headers is None:
        headers = {}
        
    # Automatically inject internal key if available
    try:
        # If already present, don't overwrite
        if "x-internal-key" in {k.lower() for k in headers.keys()}:
            pass
        else:
            # Fallback priority: config > env > hardcoded hex
            key = None
            try:
                key = current_app.config.get("INTERNAL_SECRET_KEY") or current_app.config.get("INTERNAL_KEY")
            except:
                pass
            
            if not key:
                import os
                key = os.getenv("INTERNAL_SECRET_KEY") or os.getenv("INTERNAL_KEY") or "e2120ac2ed5c147e985a36ac0db68b11295786c099587a478f15b6c9ab7797cc"
                
            headers["x-internal-key"] = key
    except Exception as e:
        print(f"⚠️ Failed to inject internal key: {e}")

    def _post():
        try:
            print(f"📡 Sending sync to {url}...")
            print(f"   Headers being sent: { {k: '***' if 'key' in k.lower() else v for k, v in headers.items()} }")
            resp = requests.post(url, json=payload, 
                                 headers=headers, timeout=5)
            if not resp.ok:
                print(f"❌ fire_and_forget ERROR [{url}] → {resp.status_code}: {resp.text}")
            else:
                # Debug log for successful sync in development
                print(f"📡 fire_and_forget SUCCESS [{url}]")
        except Exception as e:
            print(f"🔥 fire_and_forget CRASH [{url}] failed: {e}")
    gevent.spawn(_post)
