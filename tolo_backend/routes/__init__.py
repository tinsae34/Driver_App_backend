from .health import health_bp
from .driver import driver_bp
from .orders import orders_bp
from .internal import internal_bp

def register_routes(app):
    app.register_blueprint(health_bp)
    app.register_blueprint(driver_bp)
    app.register_blueprint(orders_bp)
    app.register_blueprint(internal_bp)
