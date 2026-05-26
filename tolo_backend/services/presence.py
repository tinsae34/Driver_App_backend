"""
Presence Manager - Single Source of Truth for Driver Online/Offline Status

Architecture:
- Redis TTL keys (driver_presence:{id}) are the ONLY authority for presence
- Heartbeats ONLY refresh Redis TTL (no MongoDB writes)
- Keyspace expiration listener handles offline transitions
- MongoDB is updated ONLY when keys expire (batched)
"""

import logging
import time
from datetime import datetime
from typing import Set, Optional
from bson.objectid import ObjectId
import gevent
from flask import current_app

logger = logging.getLogger(__name__)

# Driver goes offline if no heartbeat for 8 seconds
PRESENCE_TTL_SECONDS = 8

# Batch offline updates every 3 seconds
BATCH_INTERVAL_SECONDS = 3


class PresenceManager:
    """Manages driver online/offline presence using Redis TTL keys"""
    
    def __init__(self, redis_client, drivers_collection, socketio, app):
        self.redis = redis_client
        self.drivers_collection = drivers_collection
        self.socketio = socketio
        self.app = app  # Store Flask app for context
        self.offline_queue: Set[str] = set()
        self.running = False
        
    def start(self):
        """Start the presence manager background workers"""
        if not self.redis:
            logger.warning("⚠️ PresenceManager: Redis not available, presence tracking disabled")
            return
            
        self.running = True
        
        # Start keyspace listener
        gevent.spawn(self._keyspace_listener)
        
        # Start batch processor
        gevent.spawn(self._batch_processor)
        
        logger.info("✅ PresenceManager started (TTL: %ds, Batch: %ds)", 
                   PRESENCE_TTL_SECONDS, BATCH_INTERVAL_SECONDS)
    
    def stop(self):
        """Stop the presence manager"""
        self.running = False
        logger.info("🛑 PresenceManager stopped")
    
    def set_driver_online(self, driver_id: str) -> bool:
        """
        Mark driver as online - called when driver connects or sends first heartbeat
        """
        if not self.redis:
            return False
            
        try:
            key = f"driver_presence:{driver_id}"
            was_online = self.redis.exists(key)
            
            # Set/refresh TTL key
            self.redis.setex(key, PRESENCE_TTL_SECONDS, int(time.time() * 1000))
            
            # If driver was offline, update MongoDB immediately and broadcast
            if not was_online:
                now = datetime.utcnow()
                try:
                    self.drivers_collection.update_one(
                        {"_id": ObjectId(driver_id)},
                        {
                            "$set": {
                                "is_online": True,
                                "last_seen": now,
                                "last_heartbeat": now
                            }
                        }
                    )
                except Exception as e:
                    logger.error("Failed to update driver %s online in MongoDB: %s", driver_id, e)
                
                # Broadcast online status
                self._broadcast_status(driver_id, True, now)
                
                logger.info("🟢 Driver %s is now ONLINE", driver_id)
            
            return True
        except Exception as e:
            logger.error("❌ Error setting driver %s online: %s", driver_id, e)
            return False
    
    def refresh_heartbeat(self, driver_id: str) -> bool:
        """
        Refresh driver heartbeat - ONLY updates Redis TTL
        """
        if not self.redis:
            return False
            
        try:
            key = f"driver_presence:{driver_id}"
            exists = self.redis.exists(key)
            
            if exists:
                # Just refresh TTL, no MongoDB write
                self.redis.expire(key, PRESENCE_TTL_SECONDS)
                return True
            else:
                # Driver wasn't online, mark them online
                return self.set_driver_online(driver_id)
        except Exception as e:
            logger.error("❌ Error refreshing heartbeat for %s: %s", driver_id, e)
            return False
    
    def set_driver_offline(self, driver_id: str) -> bool:
        """
        Manually set driver offline (e.g., on disconnect)
        """
        if not self.redis:
            return False
            
        try:
            key = f"driver_presence:{driver_id}"
            self.redis.delete(key)
            
            # Add to offline queue for batch processing
            self.offline_queue.add(driver_id)
            
            return True
        except Exception as e:
            logger.error("❌ Error setting driver %s offline: %s", driver_id, e)
            return False
    
    def is_driver_online(self, driver_id: str) -> bool:
        """
        Check if driver is online (query Redis)
        """
        if not self.redis:
            return False
            
        try:
            key = f"driver_presence:{driver_id}"
            return self.redis.exists(key) == 1
        except Exception as e:
            logger.error("❌ Error checking driver %s presence: %s", driver_id, e)
            return False
    
    def get_online_drivers(self) -> list:
        """
        Get all online drivers
        """
        if not self.redis:
            return []
            
        try:
            keys = self.redis.keys("driver_presence:*")
            return [key.decode('utf-8').replace("driver_presence:", "") if isinstance(key, bytes) else key.replace("driver_presence:", "") for key in keys]
        except Exception as e:
            logger.error("❌ Error getting online drivers: %s", e)
            return []
    
    def _keyspace_listener(self):
        """
        Listen for Redis key expiration events
        """
        try:
            # Create a separate Redis client for pub/sub
            import redis
            
            # Get Redis URL from app config (within app context)
            with self.app.app_context():
                redis_url = self.app.config.get('REDIS_URL')
            
            subscriber = redis.from_url(redis_url)
            pubsub = subscriber.pubsub()
            
            # Subscribe to expiration events
            pubsub.psubscribe("__keyevent@0__:expired")
            
            logger.info("✅ Keyspace listener started")
            
            for message in pubsub.listen():
                if not self.running:
                    break
                    
                if message['type'] == 'pmessage':
                    key = message['data']
                    if isinstance(key, bytes):
                        key = key.decode('utf-8')
                    
                    if key.startswith("driver_presence:"):
                        driver_id = key.replace("driver_presence:", "")
                        if driver_id:
                            self.offline_queue.add(driver_id)
                            logger.info("🔴 Driver %s presence key expired, queued for offline processing", driver_id)
            
            pubsub.close()
            subscriber.close()
            
        except Exception as e:
            logger.error("❌ Keyspace listener error: %s", e)
            if self.running:
                # Restart listener after 5 seconds
                gevent.sleep(5)
                gevent.spawn(self._keyspace_listener)
    
    def _batch_processor(self):
        """
        Batch process offline drivers every 3 seconds
        """
        while self.running:
            try:
                gevent.sleep(BATCH_INTERVAL_SECONDS)
                
                if not self.offline_queue:
                    continue
                
                # Get drivers to process
                drivers_to_process = list(self.offline_queue)
                self.offline_queue.clear()
                
                if not drivers_to_process:
                    continue
                
                now = datetime.utcnow()
                bulk_ops = []
                
                for driver_id in drivers_to_process:
                    try:
                        bulk_ops.append({
                            "update_one": {
                                "filter": {"_id": ObjectId(driver_id)},
                                "update": {
                                    "$set": {
                                        "is_online": False,
                                        "socket_id": None,
                                        "last_seen": now,
                                        "is_working_today": False  # Auto-disable availability
                                    }
                                }
                            }
                        })
                    except Exception as e:
                        logger.error("Error preparing bulk op for driver %s: %s", driver_id, e)
                        continue
                
                if bulk_ops:
                    try:
                        result = self.drivers_collection.bulk_write(bulk_ops, ordered=False)
                        logger.info("📦 Batch processed %d drivers offline (matched: %d, modified: %d)", 
                                   len(bulk_ops), result.matched_count, result.modified_count)
                    except Exception as e:
                        logger.error("❌ Batch write error: %s", e)
                        # Re-add failed drivers to queue
                        for driver_id in drivers_to_process:
                            self.offline_queue.add(driver_id)
                        continue
                    
                    # Broadcast all offline events
                    for driver_id in drivers_to_process:
                        self._broadcast_status(driver_id, False, now)
                        self._broadcast_availability(driver_id, False)
                
            except Exception as e:
                logger.error("❌ Batch processor error: %s", e)
    
    def _broadcast_status(self, driver_id: str, is_online: bool, last_seen: datetime):
        """
        Broadcast driver status update to dashboard
        """
        try:
            # Emit to Socket.IO admin room
            self.socketio.emit(
                "driver_status_updated",
                {
                    "driver_id": driver_id,
                    "is_online": is_online,
                    "last_seen": last_seen.isoformat() + "Z"
                },
                room="admin_room"
            )
            
            # Also notify Node.js dashboard backend
            from tolo_backend.utils.async_http import fire_and_forget
            with self.app.app_context():
                node_url = self.app.config['NODE_BACKEND_URL']
                internal_key = self.app.config.get("INTERNAL_KEY", "tolo_internal_secret_2024")
            
            url = f"{node_url}/api/internal/driver-status-sync"
            fire_and_forget(url, {
                "driver_id": driver_id,
                "is_online": is_online
            }, headers={"x-internal-key": internal_key})
            
        except Exception as e:
            logger.error("Error broadcasting status for driver %s: %s", driver_id, e)
    
    def _broadcast_availability(self, driver_id: str, is_available: bool):
        """
        Broadcast driver availability update to dashboard
        """
        try:
            self.socketio.emit(
                "driver_availability_updated",
                {
                    "driver_id": driver_id,
                    "is_available": is_available
                },
                room="admin_room"
            )
            
            # Also notify Node.js dashboard backend
            from tolo_backend.utils.async_http import fire_and_forget
            with self.app.app_context():
                node_url = self.app.config['NODE_BACKEND_URL']
                internal_key = self.app.config.get("INTERNAL_KEY", "tolo_internal_secret_2024")
            
            url = f"{node_url}/api/internal/sync-availability"
            fire_and_forget(url, {
                "driver_id": driver_id,
                "is_available": is_available
            }, headers={"x-internal-key": internal_key})
            
        except Exception as e:
            logger.error("Error broadcasting availability for driver %s: %s", driver_id, e)


# Global instance
_presence_manager: Optional[PresenceManager] = None


def init_presence_manager(redis_client, drivers_collection, socketio, app):
    """Initialize the global presence manager"""
    global _presence_manager
    _presence_manager = PresenceManager(redis_client, drivers_collection, socketio, app)
    _presence_manager.start()
    return _presence_manager


def get_presence_manager() -> Optional[PresenceManager]:
    """Get the global presence manager instance"""
    return _presence_manager
