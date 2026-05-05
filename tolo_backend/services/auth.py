import jwt
from datetime import datetime, timedelta, timezone
from flask import current_app


def create_driver_token(driver_id: str, driver_type: str) -> str:
    """
    Creates a signed JWT for a driver.
    Expires in 30 days — driver stays logged in across app restarts.
    """
    return jwt.encode(
        {
            "sub": str(driver_id),
            "type": driver_type,
            "iat": datetime.now(timezone.utc),
            "exp": datetime.now(timezone.utc) + timedelta(days=30),
        },
        current_app.config["JWT_SECRET"],
        algorithm="HS256",
    )


def verify_driver_token(token: str) -> dict:
    """
    Verifies and decodes a JWT.
    Raises jwt.ExpiredSignatureError or jwt.InvalidTokenError on failure.
    """
    return jwt.decode(
        token,
        current_app.config["JWT_SECRET"],
        algorithms=["HS256"],
    )