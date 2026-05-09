from gevent import monkey
monkey.patch_all()

from flask import Flask
from flask_cors import CORS
from tolo_backend.config import Config
from tolo_backend.extensions import init_extensions, socketio
from tolo_backend.routes import register_routes
from tolo_backend.sockets import events  # Activate socket handlers

def create_app():
    app = Flask(__name__)
    app.config.from_object(Config)
    print(f"📡 [Config] NODE_BACKEND_URL: {app.config.get('NODE_BACKEND_URL')}")
    
    # Init CORS
    CORS(app, resources={
        r"/api/*": {
            "origins": [
                "https://front1-production-a03b.up.railway.app", 
                "*" 
            ],
            "methods": ["GET", "POST", "OPTIONS", "PUT", "DELETE"],
            "allow_headers": [
                "Content-Type", 
                "Authorization", 
                "x-internal-key"
            ]
        }
    })
    
    # Init Extensions
    init_extensions(app)
    
    # Register Blueprints
    register_routes(app)

    # Global Error Handler
    @app.errorhandler(Exception)
    def handle_exception(e):
        app.logger.error(f"Unhandled Exception: {e}")
        return {"success": False, "message": "Internal Server Error", "error": str(e)}, 500
    
    # Start Background Monitor for Stale Drivers
    from tolo_backend.services.driver import monitor_heartbeats
    from tolo_backend.extensions import redis_client
    socketio.start_background_task(monitor_heartbeats, redis_client, socketio)
    
    return app

if __name__ == "__main__":
    app = create_app()
    port = app.config.get("PORT", 8080)
    socketio.run(app, host="0.0.0.0", port=port, debug=False)
