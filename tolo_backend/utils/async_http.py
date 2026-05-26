import requests
import gevent

from flask import current_app

def fire_and_forget(url, payload, headers=None):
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

    # Generate list of alternative hosts for local/docker environments
    urls_to_try = [url]
    if "localhost:5001" in url:
        urls_to_try.append(url.replace("localhost:5001", "node_backend:5001"))
        urls_to_try.append(url.replace("localhost:5001", "127.0.0.1:5001"))
    elif "node_backend:5001" in url:
        urls_to_try.append(url.replace("node_backend:5001", "localhost:5001"))
        urls_to_try.append(url.replace("node_backend:5001", "127.0.0.1:5001"))
    elif "127.0.0.1:5001" in url:
        urls_to_try.append(url.replace("127.0.0.1:5001", "localhost:5001"))
        urls_to_try.append(url.replace("127.0.0.1:5001", "node_backend:5001"))

    def _post():
        last_error = None
        for current_url in urls_to_try:
            try:
                resp = requests.post(current_url, json=payload, headers=headers, timeout=5)
                if resp.ok:
                    print(f"✅ fire_and_forget success [{current_url}]")
                    return
                else:
                    print(f"⚠️ fire_and_forget [{current_url}] → HTTP {resp.status_code}: {resp.text}")
                    last_error = f"HTTP {resp.status_code}"
            except Exception as e:
                last_error = str(e)
                # Continue loop to try next fallback host if available
        print(f"❌ fire_and_forget completely failed for {url}. Last error: {last_error}")

    gevent.spawn(_post)
