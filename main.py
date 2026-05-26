from tolo_backend.main import create_app

app = create_app()

if __name__ == "__main__":
    import os
    from tolo_backend.extensions import socketio
    port = int(os.environ.get("PORT", 8080))
    socketio.run(app, host="0.0.0.0", port=port, debug=False)
