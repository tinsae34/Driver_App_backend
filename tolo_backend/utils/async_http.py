import requests
import gevent

from flask import current_app

def fire_and_forget(url, payload, headers=None, retries=1):
    """
    Truly async fire-and-forget HTTP POST using gevent.
    Returns immediately without blocking.
    """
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
        """Inner function that runs in separate greenlet"""
        for attempt in range(retries):
            try:
                resp = requests.post(url, json=payload, headers=headers, timeout=3)
                if resp.ok:
                    # Only log on first attempt or verbose debugging
                    if attempt == 0:
                        print(f"✅ fire_and_forget [{url}] → {resp.status_code}")
                    return  # Success, exit retry loop
                else:
                    print(f"⚠️ fire_and_forget [{url}] → {resp.status_code}")
                    if attempt < retries - 1:
                        gevent.sleep(0.5)  # Brief delay before retry
            except Exception as e:
                if attempt == retries - 1:
                    print(f"❌ fire_and_forget [{url}] failed after {retries} attempts: {e}")
                else:
                    gevent.sleep(0.5)  # Brief delay before retry
    
    # Spawn greenlet and return immediately (don't wait)
    gevent.spawn(_post)
