"""Unit tests for the shared HTTP auth header helper."""

import base64

import pytest

from reflowfy.http_auth import build_auth_headers


def test_bearer_sets_authorization():
    out = build_auth_headers({}, "bearer", "tok123")
    assert out["Authorization"] == "Bearer tok123"


def test_apikey_sets_x_api_key():
    out = build_auth_headers({}, "apikey", "key123")
    assert out["X-API-Key"] == "key123"


def test_basic_base64_encodes_user_pass():
    out = build_auth_headers({}, "basic", "alice:s3cret")
    expected = base64.b64encode(b"alice:s3cret").decode("ascii")
    assert out["Authorization"] == f"Basic {expected}"


def test_none_auth_type_leaves_headers_unchanged():
    out = build_auth_headers({"X": "1"}, None, "tok")
    assert out == {"X": "1"}


def test_unknown_auth_type_is_an_error_not_an_unauthenticated_request():
    with pytest.raises(ValueError, match="unknown auth_type 'weird'"):
        build_auth_headers({}, "weird", "tok")


def test_auth_type_is_case_insensitive():
    assert build_auth_headers({}, "Bearer", "tok") == {"Authorization": "Bearer tok"}


@pytest.mark.parametrize("token", [None, ""])
def test_an_auth_type_with_no_token_is_refused(token):
    # It sent the requests with no credentials (e.g. secret() of an empty variable).
    with pytest.raises(ValueError, match="auth_token is empty"):
        build_auth_headers({}, "bearer", token)


def test_basic_needs_user_colon_password_and_the_message_hides_the_token():
    with pytest.raises(ValueError, match="'username:password'") as info:
        build_auth_headers({}, "basic", "justapassword")
    assert "justapassword" not in str(info.value)


def test_input_dict_not_mutated():
    src = {"Content-Type": "application/json"}
    out = build_auth_headers(src, "bearer", "tok")
    assert "Authorization" not in src
    assert out is not src
