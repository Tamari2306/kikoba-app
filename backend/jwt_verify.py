"""
jwt_verify.py: STRICT verification of Supabase access tokens.

Accepts a token only if
  * its signature verifies: asymmetric keys (ES256 / RS256) via the project's public JWKS,
    or HS256 with SUPABASE_JWT_SECRET (legacy projects);
  * it has not expired (exp is required);
  * its audience is "authenticated" (a signed-in user, not the anon key).
There is NO unverified fallback: any failure returns None / raises InvalidToken.
"""
import os
import threading
from typing import Callable, Optional

import jwt

ASYMMETRIC_ALGS = ("ES256", "RS256")
AUDIENCE = "authenticated"
LEEWAY_SECONDS = 30


class InvalidToken(Exception):
    """Token rejected. str(e) is a short internal reason (never shown to users)."""


_jwks_client: Optional[jwt.PyJWKClient] = None
_jwks_lock = threading.Lock()


def _supabase_url() -> str:
    return os.environ.get("SUPABASE_URL", "").rstrip("/")


def _default_key_resolver(token: str, alg: str):
    """Return the verification key for this token."""
    global _jwks_client
    if alg in ASYMMETRIC_ALGS:
        url = _supabase_url()
        if not url:
            raise InvalidToken("SUPABASE_URL not configured")
        with _jwks_lock:
            if _jwks_client is None:
                _jwks_client = jwt.PyJWKClient(
                    f"{url}/auth/v1/.well-known/jwks.json", cache_keys=True, lifespan=600, timeout=5
                )
            client = _jwks_client
        try:
            return client.get_signing_key_from_jwt(token).key
        except jwt.PyJWKClientError as e:
            raise InvalidToken(f"jwks: {e}") from e
    if alg == "HS256":
        secret = os.environ.get("SUPABASE_JWT_SECRET", "")
        if not secret:
            raise InvalidToken("HS256 token but SUPABASE_JWT_SECRET not configured")
        return secret
    raise InvalidToken(f"algorithm not allowed: {alg}")


# Tests replace this to verify against a locally generated key.
key_resolver: Callable[[str, str], object] = _default_key_resolver


def verify(token: str) -> dict:
    """Return the verified payload or raise InvalidToken."""
    if not token or token.count(".") != 2:
        raise InvalidToken("malformed")
    try:
        header = jwt.get_unverified_header(token)
    except jwt.PyJWTError as e:
        raise InvalidToken("bad header") from e
    alg = header.get("alg", "")
    if alg not in ASYMMETRIC_ALGS + ("HS256",):
        raise InvalidToken(f"algorithm not allowed: {alg}")
    key = key_resolver(token, alg)
    try:
        payload = jwt.decode(
            token,
            key,
            algorithms=[alg],
            audience=AUDIENCE,
            leeway=LEEWAY_SECONDS,
            options={"require": ["exp", "sub", "aud"]},
        )
    except jwt.ExpiredSignatureError as e:
        raise InvalidToken("expired") from e
    except jwt.PyJWTError as e:
        raise InvalidToken(f"invalid: {type(e).__name__}") from e
    if payload.get("role") not in (None, "authenticated"):
        raise InvalidToken("not a user token")
    return payload


def verify_or_none(token: str) -> Optional[dict]:
    try:
        return verify(token)
    except InvalidToken:
        return None
