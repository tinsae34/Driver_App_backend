from flask_socketio import SocketIO
from pymongo import MongoClient, ASCENDING, DESCENDING
from flask_limiter import Limiter
from flask_limiter.util import get_remote_address
import redis
import firebase_admin
from firebase_admin import credentials
import json

class CollectionProxy:
    def __init__(self, target_name):
        self._target_name = target_name

    @property
    def _collection(self):
        val = globals()[self._target_name]
        if val is None:
            raise RuntimeError(f"MongoDB collection {self._target_name} not initialized yet")
        return val

    def __getattr__(self, name):
        return getattr(self._collection, name)

    def __getitem__(self, item):
        return self._collection[item]

    def __bool__(self):
        return globals()[self._target_name] is not None


class RedisProxy:
    @property
    def _client(self):
        val = globals()["_redis_client"]
        if val is None:
            raise RuntimeError("Redis client not initialized yet")
        return val

    def __getattr__(self, name):
        return getattr(self._client, name)

    def __bool__(self):
        return globals()["_redis_client"] is not None


socketio = SocketIO()
mongo_client: MongoClient = None

# Backing internal variables (initially None, bound by init methods)
_redis_client = None
_ordersCol = None
_drivers_collection = None
_otps_collection = None

# Public proxies — imported statically by other modules
redis_client = RedisProxy()
ordersCol = CollectionProxy("_ordersCol")
drivers_collection = CollectionProxy("_drivers_collection")
otps_collection = CollectionProxy("_otps_collection")

# Limiter — init_app() called inside init_extensions once app is available
limiter = Limiter(key_func=get_remote_address)


def init_extensions(app):
    # Order matters:
    # 1. Firebase   — no dependencies
    # 2. MongoDB    — no dependencies
    # 3. Redis      — must succeed before SocketIO so message_queue is live
    # 4. SocketIO   — depends on Redis being initialized first
    # 5. Limiter    — needs app context, uses Redis if available
    _init_firebase(app)
    _init_mongo(app)
    _init_redis(app)
    _init_socketio(app)
    _init_limiter(app)


def _init_limiter(app):
    """
    Attach limiter to the Flask app.
    If Redis is available, use it as the storage backend so
    rate limit counters are shared across all gunicorn workers.
    Without this, each worker has its own counter and a driver
    can send 3 x 9 = 27 OTPs per hour instead of 3.
    """
    redis_url = app.config.get("REDIS_URL")
    if redis_client and redis_url:
        app.config["RATELIMIT_STORAGE_URI"] = redis_url
        print("✅ Rate limiter using Redis storage")
    else:
        print("⚠️ Rate limiter using in-memory storage — counters not shared across workers")

    limiter.init_app(app)


def _init_firebase(app):
    if firebase_admin._apps:
        return  # already initialized (e.g. during testing)

    firebase_key = app.config.get("FIREBASE_KEY")
    if firebase_key:
        try:
            cred = credentials.Certificate(json.loads(firebase_key))
            print("✅ Firebase initialized from env var")
        except Exception as e:
            print(f"⚠️ Failed to parse FIREBASE_KEY: {e} — falling back to firebase-key1.json")
            if not firebase_key:
                raise RuntimeError("FIREBASE_KEY must be set in production")
    else:
        print("⚠️ FIREBASE_KEY not set — falling back to firebase-key1.json")
        cred = credentials.Certificate("firebase-key1.json")

    firebase_admin.initialize_app(cred)


def _init_mongo(app):
    global mongo_client, _ordersCol, _drivers_collection, _otps_collection

    mongo_client = MongoClient(
        app.config["MONGO_URI"],
        maxPoolSize=100,
        minPoolSize=10,
        serverSelectionTimeoutMS=5000,
        connectTimeoutMS=5000,
        socketTimeoutMS=10000,
    )

    # Verify connection at startup — fail loud rather than silently
    try:
        mongo_client.admin.command("ping")
        print("✅ MongoDB connected")
    except Exception as e:
        print(f"🔥 MongoDB connection failed: {e}")
        raise

    db_orders = mongo_client["tolo_delivery"]
    _ordersCol = db_orders["deliveries"]

    db_drivers = mongo_client["drivers"]
    _drivers_collection = db_drivers["drivers"]
    _otps_collection = db_drivers["otps"]

    # Ensure indexes — runs every startup, no-op if already exist
    _ensure_indexes()


def _safe_create_index(collection, keys, **kwargs):
    try:
        collection.create_index(keys, **kwargs)
    except Exception as e:
        # Catch index name conflicts or existing index with different options gracefully
        print(f"⚠️ Skipped index creation for {keys} on {collection.name}: {e}")

def _ensure_indexes():
    """
    Creates all indexes at startup. Safe to run repeatedly —
    skips or logs conflicts rather than crashing the app.
    """
    # ---------- orders / deliveries ----------
    _safe_create_index(ordersCol, [("status", ASCENDING)], name="idx_status")
    _safe_create_index(ordersCol, [("assigned_driver_id", ASCENDING)], name="idx_assigned_driver_id")
    _safe_create_index(ordersCol, [("createdAt", DESCENDING)], name="idx_created_desc")
    _safe_create_index(ordersCol, [("assigned_driver_id", ASCENDING), ("status", ASCENDING)], name="idx_driver_status")
    _safe_create_index(ordersCol, [("assigned_driver_id", ASCENDING), ("createdAt", DESCENDING)], name="idx_driver_created_desc")
    _safe_create_index(ordersCol, [("assigned_driver_id", ASCENDING), ("createdAt", DESCENDING), ("status", ASCENDING)], name="idx_driver_created_status")

    # ---------- drivers ----------
    _safe_create_index(drivers_collection, [("is_online", ASCENDING)], name="idx_is_online")
    _safe_create_index(drivers_collection, [("id", ASCENDING)], name="idx_driver_login_id", unique=True)
    _safe_create_index(drivers_collection, [("phone", ASCENDING)], name="idx_driver_phone", unique=True)
    _safe_create_index(drivers_collection, [("fcm_token", ASCENDING)], name="idx_fcm_token", sparse=True)
    _safe_create_index(drivers_collection, [("is_working_today", ASCENDING)], name="idx_is_working_today")
    _safe_create_index(drivers_collection, [("driver_type", ASCENDING)], name="idx_driver_type")

    # ---------- otps ----------
    _safe_create_index(otps_collection, [("phone", ASCENDING)], name="idx_otp_phone", unique=True)
    _safe_create_index(otps_collection, [("expires_at", ASCENDING)], name="idx_otp_ttl", expireAfterSeconds=0)

    print("✅ MongoDB indexes check completed")


def _init_redis(app):
    global _redis_client

    redis_url = app.config.get("REDIS_URL")
    if not redis_url:
        print("⚠️ REDIS_URL not set — running without Redis (fallback mode)")
        _redis_client = None
        return

    try:
        r = redis.from_url(
            redis_url,
            decode_responses=True,
            socket_connect_timeout=5,
            health_check_interval=30,
            socket_timeout=5,
            retry_on_timeout=True,
        )
        r.ping()

        # 🔥 ENABLE TTL EVENTS (CRITICAL)
        r.config_set("notify-keyspace-events", "Ex")

        _redis_client = r
        print("✅ Redis connected (keyspace events enabled)")
    except Exception as e:
        print(f"⚠️ Redis connection failed: {e} — running in fallback mode")
        _redis_client = None


def _init_socketio(app):
    """
    Must run AFTER _init_redis so redis_client is set
    before we decide whether to pass message_queue.
    """
    kwargs = {
        "cors_allowed_origins": "*",
        "async_mode": "gevent",
        "ping_timeout": 5,
        "ping_interval": 2,
        "close_timeout": 5,
        "manage_session": False,
    }

    redis_url = app.config.get("REDIS_URL")
    if redis_client and redis_url:
        kwargs["message_queue"] = redis_url
        print("✅ Socket.IO using Redis message queue")
    else:
        print("⚠️ Socket.IO running without Redis — single instance only")

    socketio.init_app(app, **kwargs)