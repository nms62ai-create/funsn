"""Authentication manager — user creation, password verification, JWT tokens."""

import bcrypt
import jwt
import logging
from datetime import datetime, timedelta, timezone
from typing import Optional
from storage.database import Database
from config import (
    ADMIN_USERNAME,
    DEFAULT_ADMIN_PASSWORD,
    INITIAL_ADMIN_PASSWORD,
    JWT_SECRET,
    JWT_ALGORITHM,
    JWT_EXPIRATION_HOURS,
)


class AuthManager:
    """Handles user registration, login, and JWT token management."""

    def __init__(self, db: Database):
        self._db = db

    @staticmethod
    def hash_password(password: str) -> str:
        """Hash a password using bcrypt."""
        return bcrypt.hashpw(
            password.encode("utf-8"), bcrypt.gensalt()
        ).decode("utf-8")

    @staticmethod
    def verify_password(password: str, password_hash: str) -> bool:
        """Verify a password against its bcrypt hash."""
        return bcrypt.checkpw(
            password.encode("utf-8"), password_hash.encode("utf-8")
        )

    @staticmethod
    def create_token(user_id: int, username: str) -> str:
        """Create a JWT token for a user."""
        payload = {
            "user_id": user_id,
            "username": username,
            "exp": datetime.now(timezone.utc) + timedelta(hours=JWT_EXPIRATION_HOURS),
            "iat": datetime.now(timezone.utc),
        }
        return jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)

    @staticmethod
    def decode_token(token: str) -> Optional[dict]:
        """Decode and validate a JWT token. Returns payload or None."""
        try:
            payload = jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGORITHM])
            return payload
        except (jwt.ExpiredSignatureError, jwt.InvalidTokenError):
            return None

    async def register(self, username: str, password: str) -> dict:
        """Register a new user. Returns user info + token."""
        existing = await self._db.get_user(username)
        if existing:
            raise ValueError("User already exists")

        pw_hash = self.hash_password(password)
        user_id = await self._db.create_user(username, pw_hash)
        token = self.create_token(user_id, username)

        return {"user_id": user_id, "username": username, "token": token}

    async def login(self, username: str, password: str) -> dict:
        """Authenticate user and return token."""
        user = await self._db.get_user(username)
        if not user:
            raise ValueError("Invalid credentials")

        if not self.verify_password(password, user["password_hash"]):
            raise ValueError("Invalid credentials")

        token = self.create_token(user["id"], user["username"])

        return {"user_id": user["id"], "username": username, "token": token}

    async def change_password(self, username: str, old_password: str,
                              new_password: str):
        """Change user password."""
        user = await self._db.get_user(username)
        if not user:
            raise ValueError("User not found")

        if not self.verify_password(old_password, user["password_hash"]):
            raise ValueError("Invalid old password")

        new_hash = self.hash_password(new_password)
        await self._db.update_password(username, new_hash)

    async def ensure_default_user(self):
        """Create default admin user if no users exist."""
        count = await self._db.get_user_count()
        if count == 0:
            logger = logging.getLogger("auth.manager")
            bootstrap_password = INITIAL_ADMIN_PASSWORD or DEFAULT_ADMIN_PASSWORD
            await self.register(ADMIN_USERNAME, bootstrap_password)
            logger.info("Bootstrap admin user created: %s", ADMIN_USERNAME)
