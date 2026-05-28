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
limiter = Limiter(key_func=get_remote_address)

# only redis client global is OK
redis_client = None


# ---------------------------
# INIT ENTRY POINT
# ---------------------------
def init_extensions(app):
    _init_firebase(app)
    _init_mongo(app)
    _init_redis(app)
    _init_socketio(app)
    _init_limiter(app)


# ---------------------------
# FIREBASE
# ---------------------------
def _init_firebase(app):
    if firebase_admin._apps:
        return

    firebase_key = app.config.get("FIREBASE_KEY")

    if firebase_key:
        try:
            cred = credentials.Certificate(json.loads(firebase_key))
        except Exception:
            cred = credentials.Certificate("firebase-key1.json")
    else:
        cred = credentials.Certificate("firebase-key1.json")

    firebase_admin.initialize_app(cred)
    print("✅ Firebase initialized")


# ---------------------------
# MONGO (IMPORTANT FIX HERE)
# ---------------------------
def _init_mongo(app):
    client = MongoClient(
        app.config["MONGO_URI"],
        maxPoolSize=50,
        serverSelectionTimeoutMS=5000,
        socketTimeoutMS=10000,
    )

    client.admin.command("ping")
    print("✅ MongoDB connected")

    db_orders = client["tolo_delivery"]
    db_drivers = client["drivers"]

    mongo = {
        "client": client,
        "orders": db_orders["deliveries"],
        "drivers": db_drivers["drivers"],
        "otps": db_drivers["otps"],
    }

    # 🔥 attach to Flask app (THIS FIXES YOUR BUG)
    app.extensions["mongo"] = mongo

    _ensure_indexes(app)


# ---------------------------
# SAFE ACCESSOR (CRITICAL)
# ---------------------------
def _mongo(app):
    mongo = app.extensions.get("mongo")
    if not mongo:
        raise RuntimeError("Mongo not initialized")
    return mongo


# ---------------------------
# INDEXES (SAFE VERSION)
# ---------------------------
def _ensure_indexes(app):
    print("🔄 Ensuring indexes...")

    mongo = _mongo(app)
    orders = mongo["orders"]
    drivers = mongo["drivers"]
    otps = mongo["otps"]

    def safe(col, keys, name, **kwargs):
        try:
            col.create_index(keys, name=name, **kwargs)
        except Exception as e:
            print(f"⚠️ Index skipped {name}: {e}")

    # orders
    safe(orders, [("status", ASCENDING)], "idx_status")
    safe(orders, [("assigned_driver_id", ASCENDING)], "idx_assigned_driver_id")
    safe(orders, [("createdAt", DESCENDING)], "idx_created_desc")

    safe(orders,
         [("assigned_driver_id", ASCENDING), ("status", ASCENDING)],
         "idx_driver_status")

    # drivers
    safe(drivers, [("is_online", ASCENDING)], "idx_is_online")
    safe(drivers, [("id", ASCENDING)], "idx_driver_login_id", unique=True)
    safe(drivers, [("phone", ASCENDING)], "idx_driver_phone", unique=True)

    # otps
    safe(otps, [("phone", ASCENDING)], "idx_otp_phone", unique=True)

    print("✅ Index setup completed")


# ---------------------------
# REDIS
# ---------------------------
def _init_redis(app):
    global redis_client

    url = app.config.get("REDIS_URL")
    if not url:
        redis_client = None
        print("⚠️ Redis disabled")
        return

    try:
        r = redis.from_url(url, decode_responses=True)
        r.ping()
        redis_client = r
        print("✅ Redis connected")
    except Exception as e:
        redis_client = None
        print(f"⚠️ Redis failed: {e}")


# ---------------------------
# SOCKET.IO
# ---------------------------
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
        print("✅ Socket.IO clustered")

    socketio.init_app(app, **kwargs)


# ---------------------------
# LIMITER
# ---------------------------
def _init_limiter(app):
    if redis_client and app.config.get("REDIS_URL"):
        app.config["RATELIMIT_STORAGE_URI"] = app.config["REDIS_URL"]
        print("✅ Limiter using Redis")

    limiter.init_app(app)


# ---------------------------
# SAFE ACCESS HELPERS (USE THESE EVERYWHERE)
# ---------------------------
def get_orders_collection(app):
    return app.extensions["mongo"]["orders"]

def get_drivers_collection(app):
    return app.extensions["mongo"]["drivers"]

def get_otps_collection(app):
    return app.extensions["mongo"]["otps"]