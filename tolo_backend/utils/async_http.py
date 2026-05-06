import requests
import gevent

def fire_and_forget(url, payload, headers=None, retries=0):
    """
    Spawns a gevent greenlet to perform a POST request without blocking.
    Supports optional retries with exponential backoff (basic).
    """
    def _post():
        attempt = 0
        while attempt <= retries:
            try:
                resp = requests.post(url, json=payload, 
                                     headers=headers or {}, timeout=5)
                if resp.ok:
                    return
                print(f"⚠️ fire_and_forget [{url}] → {resp.status_code} (attempt {attempt+1})")
            except Exception as e:
                print(f"⚠️ fire_and_forget [{url}] failed: {e} (attempt {attempt+1})")
            
            attempt += 1
            if attempt <= retries:
                # Basic sleep between retries
                gevent.sleep(2 * attempt)
                
    gevent.spawn(_post)
