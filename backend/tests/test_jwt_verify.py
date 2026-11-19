"""Strict token verification: no unverified fallbacks."""
import jwt
import pytest

import jwt_verify
from conftest import OTHER_KEY, make_token

SUB = "00000000-0000-4000-8000-000000000001"


def test_valid_es256_token_is_accepted():
    payload = jwt_verify.verify(make_token(SUB, "a@example.com"))
    assert payload["sub"] == SUB


@pytest.mark.parametrize(
    "token, why",
    [
        (lambda: make_token(SUB, exp_in=-120), "expired"),
        (lambda: make_token(SUB, key=OTHER_KEY), "signed by someone else"),
        (lambda: make_token(SUB, aud="anon"), "wrong audience"),
        (lambda: make_token(SUB, role="anon"), "anon role"),
        (lambda: jwt.encode({"sub": SUB, "aud": "authenticated", "exp": 9999999999}, key=None, algorithm="none"), "alg none"),
        (lambda: "not.a.jwt", "garbage"),
        (lambda: "", "empty"),
    ],
)
def test_bad_tokens_are_rejected(token, why):
    with pytest.raises(jwt_verify.InvalidToken):
        jwt_verify.verify(token())


def test_forged_unsigned_payload_is_rejected():
    """The old auth.py decoded tokens without checking the signature. Never again."""
    good = make_token(SUB, "leader@example.com")
    header, _, sig = good.split(".")
    forged_body = jwt.utils.base64url_encode(
        b'{"sub":"00000000-0000-4000-8000-0000000000ff","aud":"authenticated","exp":9999999999,"email":"leader@example.com"}'
    ).decode()
    with pytest.raises(jwt_verify.InvalidToken):
        jwt_verify.verify(f"{header}.{forged_body}.{sig}")


def test_hs256_requires_secret(monkeypatch):
    monkeypatch.delenv("SUPABASE_JWT_SECRET", raising=False)
    token = jwt.encode({"sub": SUB, "aud": "authenticated", "exp": 9999999999}, "x" * 32, algorithm="HS256")
    with pytest.raises(jwt_verify.InvalidToken):
        jwt_verify.verify(token)


def test_hs256_with_secret(monkeypatch):
    monkeypatch.setenv("SUPABASE_JWT_SECRET", "s" * 40)
    good = jwt.encode({"sub": SUB, "aud": "authenticated", "exp": 9999999999}, "s" * 40, algorithm="HS256")
    bad = jwt.encode({"sub": SUB, "aud": "authenticated", "exp": 9999999999}, "t" * 40, algorithm="HS256")
    assert jwt_verify.verify(good)["sub"] == SUB
    with pytest.raises(jwt_verify.InvalidToken):
        jwt_verify.verify(bad)


def test_auth_py_uses_strict_verification():
    import auth

    assert auth.verify_supabase_jwt(make_token(SUB, key=OTHER_KEY)) is None
    assert auth.verify_supabase_jwt(make_token(SUB))["sub"] == SUB
