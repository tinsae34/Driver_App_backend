import os

# -------------------------------------------------------
# Workers
# Socket.IO + gevent: more than 1 worker requires Redis
# message queue (you have it). But preload_app + gevent
# monkey-patching conflict — keep workers = 1 and let
# gevent's async I/O handle all concurrency instead.
# For true multi-process: use eventlet or switch to
# uvicorn/asgi. For now, 1 worker is correct.
# -------------------------------------------------------
workers = 1

worker_class = "gevent"
worker_connections = int(os.environ.get("WORKER_CONNECTIONS", 2000))

port_env = os.environ.get('PORT', '8080')
if port_env == '$PORT' or not port_env.isdigit():
    port_env = '8080'
bind = f"0.0.0.0:{port_env}"

timeout = 120
keepalive = 5
graceful_timeout = 30

# -------------------------------------------------------
# DO NOT set max_requests with Socket.IO
# Worker recycling kills all active socket connections
# on that worker — drivers get disconnected mid-delivery
# -------------------------------------------------------
# max_requests = 1000   ← removed

# -------------------------------------------------------
# preload_app must be False with gevent
# gevent's monkey.patch_all() must run before any import
# preload_app loads the app in the master (unpatched)
# then forks — forked workers inherit broken patches
# -------------------------------------------------------
preload_app = False

accesslog = "-"
errorlog = "-"
loglevel = os.environ.get("LOG_LEVEL", "info")
access_log_format = '%(h)s "%(r)s" %(s)s %(b)s %(D)sµs'

def on_starting(server):
    print(f"🚀 Gunicorn starting — {workers} worker x {worker_connections} connections")

def worker_exit(server, worker):
    print(f"⚠️ Worker {worker.pid} exited")

def post_fork(server, worker):
    print(f"✅ Worker {worker.pid} ready")
