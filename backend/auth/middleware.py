"""Auth middleware for aiohttp — validates JWT on HTTP requests and WebSocket connections."""

from aiohttp import web
from auth.manager import AuthManager

# Paths that don't require authentication
PUBLIC_PATHS = {"/api/login", "/api/register", "/login.html", "/", "/ws", "/favicon.ico"}
PUBLIC_PREFIXES = ("/css/", "/js/", "/assets/")


@web.middleware
async def auth_middleware(request: web.Request, handler):
    """HTTP middleware: checks JWT token in Authorization header or cookie."""
    path = request.path

    # Allow public paths and static files
    if path in PUBLIC_PATHS or path.startswith(PUBLIC_PREFIXES):
        return await handler(request)

    # Check Authorization header first, then cookie
    token = None
    auth_header = request.headers.get("Authorization", "")
    if auth_header.startswith("Bearer "):
        token = auth_header[7:]
    else:
        token = request.cookies.get("token")

    if not token:
        # For API requests, return 401; for pages, redirect to login
        if path.startswith("/api/"):
            raise web.HTTPUnauthorized(text="Missing authentication token")
        raise web.HTTPFound("/login.html")

    payload = AuthManager.decode_token(token)
    if not payload:
        if path.startswith("/api/"):
            raise web.HTTPUnauthorized(text="Invalid or expired token")
        raise web.HTTPFound("/login.html")

    # Attach user info to request
    request["user"] = payload
    return await handler(request)


def verify_ws_token(token: str) -> dict | None:
    """Verify a JWT token for WebSocket connections.
    Returns the decoded payload or None if invalid.
    """
    return AuthManager.decode_token(token)
