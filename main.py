from tolo_backend.main import create_app

# Initialize the modular Flask application
app = create_app()

if __name__ == "__main__":
    # This part is only for local development
    import os
    port = int(os.environ.get("PORT", 8080))
    # Note: socketio.run is called in create_app normally if you use main.py
    # but here we just export the 'app' for Gunicorn.
    # To run locally with SocketIO, you'd usually use tolo_backend/main.py directly.
    from tolo_backend.extensions import socketio
    socketio.run(app, host="0.0.0.0", port=port, debug=False)
