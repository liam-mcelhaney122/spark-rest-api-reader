import base64
import pickle
import time

from spark_rest_api_reader.auth import (
    ApiKeyAuth,
    BasicAuth,
    BearerTokenAuth,
    HeaderAuth,
    NoAuth,
    OAuth2ClientCredentialsAuth,
    build_auth_strategy,
)
from spark_rest_api_reader.config import AuthConfig


def test_no_auth_passthrough():
    headers, params = NoAuth().apply({"A": "1"}, {"p": "2"})
    assert headers == {"A": "1"}
    assert params == {"p": "2"}


def test_basic_auth_header():
    headers, _ = BasicAuth("user", "pass").apply({}, {})
    expected = base64.b64encode(b"user:pass").decode()
    assert headers["Authorization"] == f"Basic {expected}"


def test_bearer_auth_header():
    headers, _ = BearerTokenAuth("tok123").apply({}, {})
    assert headers["Authorization"] == "Bearer tok123"


def test_api_key_header_location():
    headers, params = ApiKeyAuth("secret", name="X-Api-Key", location="header").apply({}, {})
    assert headers["X-Api-Key"] == "secret"
    assert params == {}


def test_api_key_query_location():
    headers, params = ApiKeyAuth("secret", name="api_key", location="query").apply({}, {})
    assert params["api_key"] == "secret"
    assert "api_key" not in headers


def test_header_auth_merges_without_clobbering():
    headers, _ = HeaderAuth({"X-Custom": "v"}).apply({"X-Existing": "keep"}, {})
    assert headers["X-Existing"] == "keep"
    assert headers["X-Custom"] == "v"


def test_apply_does_not_mutate_inputs():
    original_headers = {"A": "1"}
    original_params = {"p": "2"}
    BearerTokenAuth("t").apply(original_headers, original_params)
    assert original_headers == {"A": "1"}
    assert original_params == {"p": "2"}


def test_build_auth_strategy_dispatches():
    cfg = AuthConfig(auth_type="bearer", token="abc")
    strategy = build_auth_strategy(cfg)
    assert isinstance(strategy, BearerTokenAuth)
    headers, _ = strategy.apply({}, {})
    assert headers["Authorization"] == "Bearer abc"


def test_oauth2_fetches_and_caches_token(mocker):
    post = mocker.patch(
        "spark_rest_api_reader.auth.httpx.post",
        return_value=mocker.Mock(
            json=lambda: {"access_token": "tok-1", "expires_in": 3600},
            raise_for_status=lambda: None,
        ),
    )
    auth = OAuth2ClientCredentialsAuth(
        token_url="https://auth.example.com/token",
        client_id="id",
        client_secret="secret",
    )
    headers, _ = auth.apply({}, {})
    assert headers["Authorization"] == "Bearer tok-1"
    headers, _ = auth.apply({}, {})
    assert headers["Authorization"] == "Bearer tok-1"
    assert post.call_count == 1  # cached, not re-fetched


def test_oauth2_refetches_after_expiry(mocker):
    responses = iter(
        [
            {"access_token": "tok-1", "expires_in": 0},
            {"access_token": "tok-2", "expires_in": 3600},
        ]
    )
    mocker.patch(
        "spark_rest_api_reader.auth.httpx.post",
        side_effect=lambda *a, **k: mocker.Mock(
            json=lambda: next(responses), raise_for_status=lambda: None
        ),
    )
    auth = OAuth2ClientCredentialsAuth(
        token_url="https://auth.example.com/token",
        client_id="id",
        client_secret="secret",
    )
    headers, _ = auth.apply({}, {})
    assert headers["Authorization"] == "Bearer tok-1"
    time.sleep(0.01)
    headers, _ = auth.apply({}, {})
    assert headers["Authorization"] == "Bearer tok-2"


def test_oauth2_is_picklable_and_resets_cached_token():
    auth = OAuth2ClientCredentialsAuth(
        token_url="https://auth.example.com/token",
        client_id="id",
        client_secret="secret",
    )
    auth._token = "cached"
    auth._expires_at = time.monotonic() + 1000
    restored = pickle.loads(pickle.dumps(auth))
    assert restored._token is None
    assert restored.client_id == "id"
