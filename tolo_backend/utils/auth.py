import jwt
from functools import wraps
from flask import request, jsonify, current_app
from tolo_backend.services.auth import verify_driver_token


# ----------------------- INTERNAL KEY -----------------------
def require_internal_key(f):
    """
    Protects internal endpoints called only by the Node.js dashboard.
    Expects header: x-internal-key: <INTERNAL_SECRET_KEY>
    """
    @wraps(f)
    def decorated(*args, **kwargs):
        expected = current_app.config.get("INTERNAL_SECRET_KEY")
        if not expected:
            return jsonify({"success": False, "message": "Internal key not configured"}), 500
        if request.headers.get("x-internal-key") != expected:
            return jsonify({"success": False, "message": "Unauthorized"}), 401
        return f(*args, **kwargs)
    return decorated


# ----------------------- DRIVER JWT -----------------------
def require_driver_auth(f):
    """
    Protects driver-facing endpoints.
    Expects header: Authorization: Bearer <token>

    On success, sets request.driver_id and request.driver_type
    so routes can use them without re-querying the DB.
    """
    @wraps(f)
    def decorated(*args, **kwargs):
        auth_header = request.headers.get("Authorization", "")
        if not auth_header.startswith("Bearer "):
            return jsonify({"success": False, "message": "Missing token"}), 401

        token = auth_header.replace("Bearer ", "").strip()
        try:
            payload = verify_driver_token(token)
            request.driver_id = payload["sub"]
            request.driver_type = payload.get("type", "official")
        except jwt.ExpiredSignatureError:
            return jsonify({"success": False, "message": "Token expired"}), 401
        except jwt.InvalidTokenError:
            return jsonify({"success": False, "message": "Invalid token"}), 401

        return f(*args, **kwargs)
    return decorated