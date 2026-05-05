import os

workers = 1

worker_class = "gevent"
worker_connections = int(os.environ.get("WORKER_CONNECTIONS", 4000))

port_env = os.environ.get('PORT', '8080')
if port_env == '$PORT' or not port_env.isdigit():
    port_env = '8080'
bind = f"0.0.0.0:{port_env}"

timeout = 120
keepalive = 5
graceful_timeout = 30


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
