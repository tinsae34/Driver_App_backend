import requests
import gevent

def fire_and_forget(url, payload, headers=None):
    def _post():
        try:
            resp = requests.post(url, json=payload, 
                                 headers=headers or {}, timeout=5)
            if not resp.ok:
                print(f"⚠️ fire_and_forget [{url}] → {resp.status_code}")
        except Exception as e:
            print(f"⚠️ fire_and_forget [{url}] failed: {e}")
    gevent.spawn(_post)
