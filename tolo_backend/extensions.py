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
import atexit

socketio = SocketIO()
mongo_client: MongoClient = None
redis_client: redis.Redis = None

# Limiter — init_app() called inside init_extensions once app is available
limiter = Limiter(key_func=get_remote_address)
# MongoDB collections — set during init, imported directly by routes/services
ordersCol = None
drivers_collection = None
otps_collection = None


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
    global mongo_client, ordersCol, drivers_collection, otps_collection

    mongo_client = MongoClient(
        app.config["MONGO_URI"],
        maxPoolSize=50,
        minPoolSize=0,
        serverSelectionTimeoutMS=5000,
        connectTimeoutMS=5000,
        socketTimeoutMS=10000,
        retryWrites=True,
    )

    # Verify connection at startup — fail loud rather than silently
    try:
        mongo_client.admin.command("ping")
        print("✅ MongoDB connected")
    except Exception as e:
        print(f"🔥 MongoDB connection failed: {e}")
        raise

    db_orders = mongo_client["tolo_delivery"]
    ordersCol = db_orders["deliveries"]

    db_drivers = mongo_client["drivers"]
    drivers_collection = db_drivers["drivers"]
    otps_collection = db_drivers["otps"]

    # Ensure indexes — runs every startup, no-op if already exist
    _ensure_indexes()

from pymongo.errors import OperationFailure

def safe_create(col, keys):
    try:
        col.create_index(keys)
    except OperationFailure as e:
        if e.code != 85:
            raise

def _ensure_indexes():
    """
    Creates all indexes at startup. Safe to run repeatedly —
    MongoDB skips creation if the index already exists.
    """
    # ---------- orders / deliveries ----------
    safe_create(ordersCol, [("status", ASCENDING)])
    safe_create(ordersCol, [("assigned_driver_id", ASCENDING)])
    safe_create(ordersCol, [("createdAt", DESCENDING)])
    safe_create(ordersCol, [("assigned_driver_id", ASCENDING), ("status", ASCENDING)])
    safe_create(ordersCol, [("assigned_driver_id", ASCENDING), ("createdAt", DESCENDING)])
    safe_create(ordersCol, [("assigned_driver_id", ASCENDING), ("createdAt", DESCENDING), ("status", ASCENDING)])

    # ---------- drivers ----------
    safe_create(drivers_collection, [("is_online", ASCENDING)])
    safe_create(drivers_collection, [("id", ASCENDING)], unique=True)
    safe_create(drivers_collection, [("phone", ASCENDING)], unique=True)
    safe_create(drivers_collection, [("fcm_token", ASCENDING)], sparse=True)
    safe_create(drivers_collection, [("is_working_today", ASCENDING)])
    safe_create(drivers_collection, [("driver_type", ASCENDING)])

    # ---------- otps ----------
    safe_create(otps_collection, [("phone", ASCENDING)], unique=True)
    safe_create(otps_collection, [("expires_at", ASCENDING)], expireAfterSeconds=0)

    print("✅ MongoDB indexes ensured")


def _init_redis(app):
    global redis_client

    redis_url = app.config.get("REDIS_URL")
    if not redis_url:
        print("⚠️ REDIS_URL not set — running without Redis (fallback mode)")
        redis_client = None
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

        #ENABLE TTL EVENTS 
        try:
            r.config_set("notify-keyspace-events", "Ex")
            print("✅ Redis keyspace notifications enabled")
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
        "ping_timeout": 60,
        "ping_interval": 25,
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

@atexit.register
def shutdown_extensions():
    global mongo_client, redis_client
    if mongo_client:
        mongo_client.close()
        print("✅ MongoDB connection closed")
    if redis_client:
        redis_client.close()
        print("✅ Redis connection closed")