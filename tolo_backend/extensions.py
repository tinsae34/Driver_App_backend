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

# =============================
# GLOBALS
# =============================

socketio = SocketIO()
mongo_client: MongoClient = None
redis_client: redis.Redis = None

limiter = Limiter(key_func=get_remote_address)

ordersCol = None
drivers_collection = None
otps_collection = None


# =============================
# SINGLE SOURCE OF TRUTH INDEXES
# =============================

INDEX_SPEC = {
    "deliveries": [
        {"keys": [("status", ASCENDING)], "name": "idx_status"},
        {"keys": [("assigned_driver_id", ASCENDING)], "name": "idx_assigned_driver_id"},
        {"keys": [("createdAt", DESCENDING)], "name": "idx_created_desc"},
        {"keys": [("assigned_driver_id", ASCENDING), ("status", ASCENDING)], "name": "idx_driver_status"},
        {"keys": [("assigned_driver_id", ASCENDING), ("createdAt", DESCENDING)], "name": "idx_driver_created_desc"},
        {"keys": [("assigned_driver_id", ASCENDING), ("createdAt", DESCENDING), ("status", ASCENDING)],
         "name": "idx_driver_created_status"},
    ],
    "drivers": [
        {"keys": [("is_online", ASCENDING)], "name": "idx_is_online"},
        {"keys": [("id", ASCENDING)], "name": "idx_driver_login_id", "unique": True},
        {"keys": [("phone", ASCENDING)], "name": "idx_driver_phone", "unique": True},
        {"keys": [("fcm_token", ASCENDING)], "name": "idx_fcm_token", "sparse": True},
        {"keys": [("is_working_today", ASCENDING)], "name": "idx_is_working_today"},
        {"keys": [("driver_type", ASCENDING)], "name": "idx_driver_type"},
    ],
    "otps": [
        {"keys": [("phone", ASCENDING)], "name": "idx_otp_phone", "unique": True},
        {"keys": [("expires_at", ASCENDING)], "name": "idx_otp_ttl", "expireAfterSeconds": 0},
    ],
}


# =============================
# MAIN INIT
# =============================

def init_extensions(app):
    _init_firebase(app)
    _init_mongo(app)
    _init_redis(app)
    _init_socketio(app)
    _init_limiter(app)


# =============================
# FIREBASE
# =============================

def _init_firebase(app):
    if firebase_admin._apps:
        return

    key = app.config.get("FIREBASE_KEY")

    if key:
        try:
            cred = credentials.Certificate(json.loads(key))
        except Exception:
            cred = credentials.Certificate("firebase-key1.json")
    else:
        cred = credentials.Certificate("firebase-key1.json")

    firebase_admin.initialize_app(cred)
    print("✅ Firebase initialized")


# =============================
# MONGO
# =============================

def _init_mongo(app):
    global mongo_client, ordersCol, drivers_collection, otps_collection

    mongo_client = MongoClient(
        app.config["MONGO_URI"],
        maxPoolSize=50,
        minPoolSize=0,
        serverSelectionTimeoutMS=5000,
        connectTimeoutMS=5000,
        socketTimeoutMS=10000,
    )

    mongo_client.admin.command("ping")
    print("✅ MongoDB connected")

    db_orders = mongo_client["tolo_delivery"]
    db_drivers = mongo_client["drivers"]

    ordersCol = db_orders["deliveries"]
    drivers_collection = db_drivers["drivers"]
    otps_collection = db_drivers["otps"]

    _ensure_indexes_safe()


# =============================
# SAFE INDEX ENGINE (FIX)
# =============================

def _ensure_indexes_safe():
    """
    Fully idempotent index manager:
    - compares existing indexes
    - avoids duplicate creation
    - avoids IndexOptionsConflict
    """

    def sync_indexes(collection, specs):
        existing = {
            tuple(i["key"].items()): i
            for i in collection.list_indexes()
        }

        for spec in specs:
            keys = tuple(spec["keys"])

            # already exists → skip
            if keys in existing:
                continue

            try:
                kwargs = {
                    "name": spec.get("name"),
                    "unique": spec.get("unique", False),
                    "sparse": spec.get("sparse", False),
                }

                # remove None values
                kwargs = {k: v for k, v in kwargs.items() if v is not None}

                collection.create_index(spec["keys"], **kwargs)

            except Exception as e:
                print(f"⚠️ Index skipped {spec['name']}: {e}")

    sync_indexes(ordersCol, INDEX_SPEC["deliveries"])
    sync_indexes(drivers_collection, INDEX_SPEC["drivers"])
    sync_indexes(otps_collection, INDEX_SPEC["otps"])

    print("✅ Index sync completed safely")


# =============================
# REDIS
# =============================

def _init_redis(app):
    global redis_client

    url = app.config.get("REDIS_URL")
    if not url:
        print("⚠️ Redis disabled")
        redis_client = None
        return

    try:
        r = redis.from_url(url, decode_responses=True)
        r.ping()

        try:
            r.config_set("notify-keyspace-events", "Ex")
        except Exception:
            pass

        redis_client = r
        print("✅ Redis connected")
    except Exception as e:
        print(f"⚠️ Redis fallback: {e}")
        redis_client = None


# =============================
# SOCKETIO
# =============================

def _init_socketio(app):
    kwargs = {
        "cors_allowed_origins": "*",
        "async_mode": "gevent",
        "ping_timeout": 60,
        "ping_interval": 25,
        "manage_session": False,
    }

    if redis_client and app.config.get("REDIS_URL"):
        kwargs["message_queue"] = app.config["REDIS_URL"]
        print("✅ Socket.IO clustered via Redis")
    else:
        print("⚠️ Socket.IO single instance mode")

    socketio.init_app(app, **kwargs)


# =============================
# LIFECYCLE CLEANUP
# =============================

@atexit.register
def shutdown():
    global mongo_client, redis_client

    if mongo_client:
        mongo_client.close()

    if redis_client:
        redis_client.close()