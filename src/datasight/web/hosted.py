"""Hosted (multi-user) mode for the datasight web server.

With ``DATASIGHT_HOSTED=1`` an upstream layer authenticates users and names
the user on every request. Behind an AWS Application Load Balancer that
authenticates users (``DATASIGHT_ALB_ARN`` set), the name comes from a claim of
the load balancer's signed ``x-amzn-oidc-data`` token, which is verified.
Otherwise it is read from a trusted header. The server then:

- rejects ``/api`` requests that carry no valid user name;
- serves only the projects listed in ``DATASIGHT_PROJECTS``;
- refuses endpoints that reach the server's filesystem or change a project.

Only the upstream layer may be able to reach the server: anyone who can
connect to it directly can send any user name in the header (but cannot sign
a load balancer token).
"""

from __future__ import annotations

import asyncio
import getpass
import os
import re
import time
import urllib.request
from urllib.parse import urlsplit
from contextvars import ContextVar
from pathlib import Path

from fastapi import Request
from fastapi.responses import JSONResponse
from loguru import logger

DEFAULT_USER_HEADER = "X-Datasight-User"

# Letters, digits and the punctuation found in user names and email addresses.
# User names become storage keys, so nothing else is accepted.
_USER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.@+-]{0,127}$")

# (method or "*", path prefix) pairs refused in hosted mode.
_BLOCKED: tuple[tuple[str, str], ...] = (
    ("*", "/api/explore"),
    ("*", "/api/add-files"),
    ("*", "/api/projects/validate"),
    ("DELETE", "/api/projects/recent/"),
    ("POST", "/api/settings/llm"),
    ("POST", "/api/settings/second-opinion-llm"),
    ("*", "/api/tidy"),
    ("POST", "/api/measures/editor"),
)


def is_hosted() -> bool:
    return os.environ.get("DATASIGHT_HOSTED", "").strip().lower() in {"1", "true", "yes", "on"}


def user_header() -> str:
    return os.environ.get("DATASIGHT_USER_HEADER", "").strip() or DEFAULT_USER_HEADER


ALB_DATA_HEADER = "x-amzn-oidc-data"
DEFAULT_USER_CLAIM = "email"
# Key ids go into a URL before the token is verified, so only these characters.
_KID_RE = re.compile(r"^[A-Za-z0-9-]{1,64}$")
# Load balancer public keys by key id. Keys never change, so they are never evicted.
_alb_keys: dict[str, bytes] = {}


def alb_arn() -> str:
    return os.environ.get("DATASIGHT_ALB_ARN", "").strip()


def _alb_key_url(arn: str, kid: str) -> str:
    region = arn.split(":")[3]
    if region.startswith("us-gov-"):
        return f"https://s3-{region}.amazonaws.com/aws-elb-public-keys-prod-{region}/{kid}"
    return f"https://public-keys.auth.elb.{region}.amazonaws.com/{kid}"


def _fetch_alb_key(url: str) -> bytes:
    """A load balancer's public key, PEM-encoded."""
    with urllib.request.urlopen(url, timeout=10) as response:  # noqa: S310 (https only)
        return response.read()


async def alb_user(token: str, arn: str) -> str | None:
    """The user named by an ALB ``x-amzn-oidc-data`` token, or None if it isn't valid.

    The token must be signed by AWS for the load balancer ``arn`` and unexpired.
    The load balancer puts the expiry in the (signed) header; a payload ``exp``,
    if any, is checked too. The name is the claim ``DATASIGHT_USER_CLAIM`` (default ``email``).
    """
    import jwt

    try:
        header = jwt.get_unverified_header(token)
        kid = str(header.get("kid", ""))
        if not _KID_RE.fullmatch(kid):
            return None
        key = _alb_keys.get(kid)
        if key is None:
            key = await asyncio.to_thread(_fetch_alb_key, _alb_key_url(arn, kid))
            _alb_keys[kid] = key
        claims = jwt.decode(token, key, algorithms=["ES256"])
    except (jwt.PyJWTError, OSError, ValueError) as exc:
        logger.warning(f"Refused load balancer token: {exc}")
        return None
    # The header is covered by the signature, so its fields can be trusted now.
    if header.get("signer") != arn:
        logger.warning(f"Refused load balancer token signed by {header.get('signer')!r}")
        return None
    exp = header.get("exp")
    if not isinstance(exp, int | float) or isinstance(exp, bool) or exp <= time.time():
        logger.warning(f"Refused load balancer token with expiry {exp!r}")
        return None
    claim = os.environ.get("DATASIGHT_USER_CLAIM", "").strip() or DEFAULT_USER_CLAIM
    if claim == "email" and claims.get("email_verified") in (False, "false"):
        # Anyone could claim this address; it would give them its owner's content.
        logger.warning("Refused load balancer token with an unverified email")
        return None
    value = claims.get(claim)
    return value.strip() if isinstance(value, str) else None


async def _caller(request: Request) -> str:
    """The user the upstream layer names; empty if none."""
    arn = alb_arn()
    if arn:
        token = request.headers.get(ALB_DATA_HEADER, "")
        return (await alb_user(token, arn) or "") if token else ""
    return request.headers.get(user_header(), "").strip()


# The caller of the request being handled. Set by identity_middleware; the
# request's tasks and worker threads inherit it.
_request_user: ContextVar[str | None] = ContextVar("datasight_request_user", default=None)


def local_user() -> str:
    """Owner of content created in single-user (local) mode."""
    try:
        return getpass.getuser()
    except Exception:
        return "local"


def valid_user(name: str) -> bool:
    return bool(_USER_RE.fullmatch(name))


def project_catalog() -> list[str]:
    """Resolved project directories from ``DATASIGHT_PROJECTS`` (``os.pathsep``-separated)."""
    raw = os.environ.get("DATASIGHT_PROJECTS", "")
    return [str(Path(p).expanduser().resolve()) for p in raw.split(os.pathsep) if p.strip()]


def in_catalog(path: str) -> bool:
    return str(Path(path).expanduser().resolve()) in project_catalog()


def _blocked(method: str, path: str) -> bool:
    return any((m == "*" or m == method) and path.startswith(p) for m, p in _BLOCKED)


def _cross_site(request: Request) -> bool:
    """A browser request another site started (CSRF).

    Browsers send these without asking first (a POST with a text/plain body,
    which request.json() parses anyway; a GET that runs the LLM), with the
    user's cookies. Clients that aren't browsers send neither header.
    """
    site = request.headers.get("sec-fetch-site")
    if site is not None:
        return site not in {"same-origin", "none"}
    # No Fetch Metadata: plain HTTP to a host other than localhost, or an old
    # browser. Its Origin, sent with every POST, must be this server.
    origin = request.headers.get("origin")
    if origin is None:
        return False
    return urlsplit(origin).netloc.lower() != request.headers.get("host", "").lower()


async def identity_middleware(request: Request, call_next):
    """Set ``request.state.user``; in hosted mode, require it and refuse local-only routes.

    In both modes, refuse ``/api`` requests that another site started.
    """
    if request.url.path.startswith("/api/") and _cross_site(request):
        return JSONResponse({"error": "Cross-site request refused"}, status_code=403)
    if not is_hosted():
        request.state.user = local_user()
        _request_user.set(request.state.user)
        return await call_next(request)

    path = request.url.path
    if not path.startswith("/api/"):
        return await call_next(request)

    user = await _caller(request)
    if not valid_user(user):
        return JSONResponse({"error": "Missing or invalid user"}, status_code=401)
    if _blocked(request.method, path):
        return JSONResponse({"error": "Not available in hosted mode"}, status_code=403)
    request.state.user = user
    _request_user.set(user)
    return await call_next(request)


def current_user(request: Request) -> str:
    """The caller, as set by :func:`identity_middleware`."""
    return getattr(request.state, "user", None) or local_user()


def request_user() -> str:
    """Owner of user content for the code running now.

    In hosted mode this is the request's caller, and outside a request it is
    an error, so content can't silently land under the server's account.
    """
    user = _request_user.get()
    if user is not None:
        return user
    if is_hosted():
        msg = "No user for this request"
        raise PermissionError(msg)
    return local_user()
