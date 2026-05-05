from flask import Blueprint, jsonify
from tolo_backend.utils.time import get_forced_local_time

health_bp = Blueprint("health", __name__)

@health_bp.get("/api/health")
def health_check():
    return jsonify({
        "success": True, 
        "status": "ok", 
        "time": get_forced_local_time().isoformat()
    })
