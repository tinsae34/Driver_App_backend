from gevent import monkey

monkey.patch_all()

from flask_socketio import SocketIO
from pymongo import MongoClient, ASCENDING, DESCENDING
from flask_limiter import Limiter
from flask_limiter.util import get_remote_address
import redis
import firebase_admin
from firebase_admin import credentials
import json

socketio = SocketIO()
mongo_client: MongoClient = None
redis_client: redis.Redis = None

# Limiter — init_app() called inside init_extensions once app is available
limiter = Limiter(key_func=get_remote_address)


class CollectionProxy:
    """
    A lazy proxy for a PyMongo collection.

    Problem: route/service modules do
        ``from tolo_backend.extensions import drivers_collection``
    at *import time*, before init_extensions() has run. That binds the name
    to ``None`` forever — the later assignment inside _init_mongo() is never
    seen by the already-imported references.

    Solution: export a CollectionProxy instance instead of None. The proxy
    object exists from the very first import, so callers get a real object.
    All attribute accesses (find_one, find, update_one, …) are forwarded to
    the real PyMongo Collection once _init_mongo() calls proxy._set(col).
    """

    def __init__(self, name: str):
        self._name = name          # for helpful error messages
        self._col = None           # filled in by _init_mongo

    def _set(self, collection):
        """Called once by _init_mongo() to wire up the real collection."""
        self._col = collection

    def __getattr__(self, item):
        if item.startswith("_"):
            raise AttributeError(item)
        if self._col is None:
            raise RuntimeError(
                f"CollectionProxy '{self._name}' accessed before "
                "init_extensions() was called. Check your startup order."
            )
        return getattr(self._col, item)

    def __repr__(self):
        status = repr(self._col) if self._col is not None else "<not initialised>"
        return f"CollectionProxy({self._name!r}, col={status})"


# MongoDB collection proxies — importable immediately; wired in _init_mongo()
ordersCol: CollectionProxy = CollectionProxy("ordersCol")
drivers_collection: CollectionProxy = CollectionProxy("drivers_collection")
otps_collection: CollectionProxy = CollectionProxy("otps_collection")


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
    global mongo_client

    mongo_client = MongoClient(
        app.config["MONGO_URI"],
        maxPoolSize=30,
        minPoolSize=5,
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
    ordersCol._set(db_orders["deliveries"])

    db_drivers = mongo_client["drivers"]
    drivers_collection._set(db_drivers["drivers"])
    otps_collection._set(db_drivers["otps"])

    # Ensure indexes — runs every startup, no-op if already exist
    _ensure_indexes()

from pymongo import ASCENDING, DESCENDING


def _get_index_key_map(collection):
    """
    Returns: {tuple(key_pattern): index_name}
    """
    indexes = collection.index_information()
    key_map = {}

    for name, spec in indexes.items():
        key_map[tuple(spec["key"])] = name

    return key_map


def _ensure_index_identity(collection, keys, name, unique=False, sparse=False, ttl=None):
    """
    Enforces index identity:
    - If same keys exist → do nothing
    - If different name exists → reuse or rename safely
    - If conflict → drop old and recreate
    """

    try:
        existing = _get_index_key_map(collection)

        key_tuple = tuple(keys)

        # 1. EXACT MATCH EXISTS → DO NOTHING
        if key_tuple in existing:
            return

        # 2. SAME NAME EXISTS BUT DIFFERENT KEYS → DROP IT
        for k, existing_name in existing.items():
            if existing_name == name:
                collection.drop_index(name)
                break

        # 3. CONFLICT: SAME KEYS DIFFERENT NAME → DROP OLD
        for k, existing_name in existing.items():
            if k == key_tuple and existing_name != name:
                collection.drop_index(existing_name)

        # 4. CREATE CLEAN INDEX
        kwargs = {"name": name, "unique": unique, "sparse": sparse}

        if ttl is not None:
            kwargs["expireAfterSeconds"] = ttl

        collection.create_index(keys, **kwargs)

    except Exception as e:
        print(f"⚠️ Index safe-guard triggered for {name}: {e}")

def _ensure_indexes():
    print("🔄 Enforcing index identity...")

    # ORDERS
    _ensure_index_identity(ordersCol, [("status", ASCENDING)], "idx_status")
    _ensure_index_identity(ordersCol, [("assigned_driver_id", ASCENDING)], "idx_assigned_driver_id")
    _ensure_index_identity(ordersCol, [("createdAt", DESCENDING)], "idx_created_desc")

    _ensure_index_identity(
        ordersCol,
        [("assigned_driver_id", ASCENDING), ("status", ASCENDING)],
        "idx_driver_status"
    )

    _ensure_index_identity(
        ordersCol,
        [("assigned_driver_id", ASCENDING), ("createdAt", DESCENDING)],
        "idx_driver_created_desc"
    )

    _ensure_index_identity(
        ordersCol,
        [("assigned_driver_id", ASCENDING), ("createdAt", DESCENDING), ("status", ASCENDING)],
        "idx_driver_created_status"
    )

    # DRIVERS
    _ensure_index_identity(drivers_collection, [("is_online", ASCENDING)], "idx_is_online")
    _ensure_index_identity(drivers_collection, [("id", ASCENDING)], "idx_driver_login_id", unique=True)
    _ensure_index_identity(drivers_collection, [("phone", ASCENDING)], "idx_driver_phone", unique=True)
    _ensure_index_identity(drivers_collection, [("fcm_token", ASCENDING)], "idx_fcm_token", sparse=True)
    _ensure_index_identity(drivers_collection, [("is_working_today", ASCENDING)], "idx_is_working_today")
    _ensure_index_identity(drivers_collection, [("driver_type", ASCENDING)], "idx_driver_type")

    # OTPS
    _ensure_index_identity(
        otps_collection,
        [("phone", ASCENDING)],
        "idx_otp_phone",
        unique=True
    )

    _ensure_index_identity(
        otps_collection,
        [("expires_at", ASCENDING)],
        "idx_otp_ttl",
        ttl=0
    )

    print("✅ Index identity enforced safely")


def _init_redis(app):
    global redis_client

    redis_url = app.config.get("REDIS_URL")
    if not redis_url:
        print("⚠️ REDIS_URL not set — running without Redis (fallback mode)")
        redis_client = None
        return

    try:
        # In your _init_redis function:
        r = redis.from_url(
            redis_url,
            decode_responses=True,
            socket_connect_timeout=10, # Increased
            socket_timeout=10,         # Increased
            health_check_interval=10,  # More frequent
            retry_on_timeout=True,
            max_connections=20         # ADD THIS: Connection pool
        )
        r.ping()

        #ENABLE TTL EVENTS 
        try:
            r.config_set("notify-keyspace-events", "Ex")
        except Exception as e:
            print(f"⚠️ Could not enable keyspace events: {e}")

        redis_client = r
        print("✅ Redis connected (keyspace events enabled)")
    except Exception as e:
        print(f"⚠️ Redis connection failed: {e} — running in fallback mode")
        redis_client = None


def _init_socketio(app):
    """
    Must run AFTER _init_redis so redis_client is set
    before we decide whether to pass message_queue.
    """
    kwargs = {
        "cors_allowed_origins": "*",
        "async_mode": "gevent",
        "ping_timeout": 120,
        "ping_interval": 30,
        "manage_session": False,
        "logger": False,
        "engineio_logger": False,
    }

    redis_url = app.config.get("REDIS_URL")
    if redis_client and redis_url:
        kwargs["message_queue"] = redis_url
        print("✅ Socket.IO using Redis message queue")
    else:
        print("⚠️ Socket.IO running without Redis — single instance only")

    socketio.init_app(app, **kwargs)