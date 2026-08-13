import json
from datetime import datetime, timezone

LOCATION_TTL_SECONDS = 30  # drivers vanish from map after no location updates for 30s
PRESENCE_TTL_SECONDS = 45  # fallback presence TTL when socket disconnect is missed


def build_location_payload(driver_id, lat, lng, accuracy=None, speed=None, heading=None):
    payload = {
        "driver_id": str(driver_id),
        "latitude": float(lat),
        "longitude": float(lng),
        "updated_at": datetime.now(timezone.utc).isoformat()
    }
    if accuracy is not None:
        payload["accuracy"] = float(accuracy)
    if speed is not None:
        payload["speed"] = float(speed)
    if heading is not None:
        payload["heading"] = float(heading)
    return payload


def publish_location(redis_client, payload):
    if not redis_client:
        return False
    try:
        driver_id = payload["driver_id"]
        serialized = json.dumps(payload)
        lat = payload["latitude"]
        lng = payload["longitude"]

        pipe = redis_client.pipeline()
        # Snapshot with TTL — auto-expires stale driver positions from the map.
        pipe.hset("driver_locations", driver_id, serialized)
        pipe.set(f"driver_location_ttl:{driver_id}", "1", ex=LOCATION_TTL_SECONDS)
        # Presence TTL is a backup offline signal when a disconnect event is missed.
        pipe.set(f"driver_presence:{driver_id}", "online", ex=PRESENCE_TTL_SECONDS)
        
        # Store in geospatial index for nearby driver queries (no options, just coordinates)
        pipe.execute_command("GEOADD", "driver_locations_geo", str(lng), str(lat), driver_id)
        
        # Store detailed location data for Mini App access (5 min TTL)
        pipe.set(f"driver_location:{driver_id}", serialized, ex=300)
        
        # Stream for Node.js real-time pipeline
        pipe.xadd(
            "driver_location_stream",
            {"data": serialized, "event_id": payload.get("event_id", "")},
            maxlen=10000,
            approximate=True
        )
        results = pipe.execute()
        
        # Check if stream write succeeded (results[5] is the XADD response)
        stream_id = results[5] if len(results) > 5 else None
        if stream_id:
            print(f"✅ Published location to stream for driver {driver_id}: {stream_id}")
            return True
        else:
            print(f"⚠️ Stream write returned None for driver {driver_id}")
            return False
    except Exception as e:
        print(f"⚠️ Failed to publish location: {e}")
        return False

def save_driver_location(redis_client, driver_id, lat, lng, accuracy=None):
    payload = build_location_payload(driver_id, lat, lng, accuracy)
    return publish_location(redis_client, payload)


def refresh_driver_presence(redis_client, driver_id):
    if not redis_client:
        return
    try:
        redis_client.set(f"driver_presence:{driver_id}", "online", ex=PRESENCE_TTL_SECONDS)
    except Exception as e:
        print(f"⚠️ Failed to refresh driver presence: {e}")


def mark_driver_offline(redis_client, driver_id):
    if not redis_client:
        return
    try:
        redis_client.delete(f"driver_presence:{driver_id}")
        redis_client.delete(f"driver_location_ttl:{driver_id}")
        print(f"🔴 Driver {driver_id} marked offline (presence + location TTL removed)")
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