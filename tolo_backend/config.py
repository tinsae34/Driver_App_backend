import os
from dotenv import load_dotenv

load_dotenv()

class Config:
    AFRO_MESSAGE_API_KEY = os.getenv("AFRO_MESSAGE_API_KEY")
    AFRO_SENDER_ID = os.getenv("AFRO_SENDER_ID")
    MONGO_URI = os.getenv("MONGO_URI")
    MONGO_DB_NAME = os.getenv("MONGO_DB_NAME", "drivers")
    NODE_BACKEND_URL = os.getenv("DASHBOARD_BACKEND_URL").rstrip("/")
    REDIS_URL = os.getenv("REDIS_URL")
    FIREBASE_KEY = os.getenv("FIREBASE_KEY")
    # Accept either name so Python and Node.js env vars are always compatible
    INTERNAL_SECRET_KEY = os.getenv("INTERNAL_SECRET_KEY") or os.getenv("INTERNAL_KEY")
    PORT = int(os.getenv("PORT", 8080))
    JWT_SECRET = os.getenv("JWT_SECRET")
