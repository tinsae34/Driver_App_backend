from functools import wraps
from flask import request, jsonify, current_app

def require_internal_key(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        expected = current_app.config.get("INTERNAL_SECRET_KEY")
        if not expected or request.headers.get("x-internal-key") != expected:
            return jsonify({"success": False, "message": "Unauthorized"}), 401
        return f(*args, **kwargs)
    return decorated
