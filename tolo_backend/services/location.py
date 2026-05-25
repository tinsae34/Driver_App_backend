import json
from datetime import datetime, timezone

LOCATION_TTL_SECONDS = 10  # driver vanishes from map after 10s of no updates


def build_location_payload(driver_id, lat, lng, accuracy=None):
    payload = {
        "driver_id": str(driver_id),
        "latitude": float(lat),
        "longitude": float(lng),
        "updated_at": datetime.now(timezone.utc).isoformat()
    }
    if accuracy is not None:
        payload["accuracy"] = float(accuracy)
    return payload


def publish_location(redis_client, payload):
    if not redis_client:
        return False
    try:
        driver_id = payload["driver_id"]
        serialized = json.dumps(payload)

        pipe = redis_client.pipeline()
        # Snapshot with TTL — auto-expires stale drivers, no manual cleanup needed
        pipe.hset("driver_locations", driver_id, serialized)
        pipe.set(f"driver_location_ttl:{driver_id}", "1", ex=LOCATION_TTL_SECONDS)
        # Stream for Node.js real-time pipeline
        pipe.xadd(
            "driver_location_stream",
            {"data": serialized, "event_id": payload.get("event_id", "")},
            maxlen=10000,
            approximate=True
        )
        pipe.execute()
        return True
    except Exception as e:
        print(f"⚠️ Failed to publish location: {e}")
        return False

def save_driver_location(redis_client, driver_id, lat, lng, accuracy=None):
    payload = build_location_payload(driver_id, lat, lng, accuracy)
    return publish_location(redis_client, payload)

def mark_driver_offline(redis_client, driver_id):
    """
    Called on disconnect. Marks driver offline without immediately removing
    their last known position — Node.js TTL watcher handles map removal.
    """
    if not redis_client:
        return
    try:
        # Delete the TTL sentinel — Node.js expired-key listener removes from map
        redis_client.delete(f"driver_location_ttl:{driver_id}")
        print(f"🔴 Driver {driver_id} marked offline (TTL key removed)")
    except Exception as e:
        print(f"⚠️ Failed to mark driver offline: {e}")


def get_all_driver_locations(redis_client):
    if not redis_client:
        return {}
    try:
        locations = redis_client.hgetall("driver_locations")
        if not locations:
            return {}
        pipe = redis_client.pipeline()
        driver_ids = list(locations.keys())
        for d_id in driver_ids:
            pipe.exists(f"driver_location_ttl:{d_id}")
        ttl_results = pipe.execute()

        active = {}
        for d_id, is_active in zip(driver_ids, ttl_results):
            if is_active:
                try:
                    active[d_id] = json.loads(locations[d_id])
                except json.JSONDecodeError:
                    pass  
        return active
    except Exception as e:
        print(f"⚠️ Failed to get all driver locations: {e}")
        return {}