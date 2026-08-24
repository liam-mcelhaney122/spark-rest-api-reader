"""
Auth strategies for the REST API data source.

Every strategy is a small, picklable object (no open sockets/sessions held
across the pickle boundary) exposing `.apply(headers, params) -> (headers,
params)`, since Spark serializes the `DataSourceReader`/`InputPartition`
graph out to executors. OAuth2 strategies fetch and cache a token lazily
the first time `.apply()` runs on a given process, so each executor fetches
its own token at most once (or again after expiry).
"""

from __future__ import annotations

import base64
import threading
import time

import httpx

from .config import AuthConfig, ConfigError


class AuthStrategy:
    def apply(self, headers: dict, params: dict) -> tuple:
        """Return (headers, params) with auth applied. Must not mutate inputs."""
        return dict(headers), dict(params)


class NoAuth(AuthStrategy):
    pass


class BasicAuth(AuthStrategy):
    def __init__(self, username: str, password: str):
        self.username = username
        self.password = password

    def apply(self, headers: dict, params: dict) -> tuple:
        headers = dict(headers)
        token = base64.b64encode(f"{self.username}:{self.password}".encode()).decode()
        headers["Authorization"] = f"Basic {token}"
        return headers, dict(params)


class BearerTokenAuth(AuthStrategy):
    def __init__(self, token: str):
        self.token = token

    def apply(self, headers: dict, params: dict) -> tuple:
        headers = dict(headers)
        headers["Authorization"] = f"Bearer {self.token}"
        return headers, dict(params)


class ApiKeyAuth(AuthStrategy):
    def __init__(self, key: str, name: str = "X-API-Key", location: str = "header"):
        self.key = key
        self.name = name
        self.location = location

    def apply(self, headers: dict, params: dict) -> tuple:
        headers = dict(headers)
        params = dict(params)
        if self.location == "query":
            params[self.name] = self.key
        else:
            headers[self.name] = self.key
        return headers, params


class HeaderAuth(AuthStrategy):
    """Generic escape hatch: attach an arbitrary, pre-built set of headers."""

    def __init__(self, headers: dict):
        self.headers = dict(headers)

    def apply(self, headers: dict, params: dict) -> tuple:
        merged = dict(headers)
        merged.update(self.headers)
        return merged, dict(params)


class OAuth2ClientCredentialsAuth(AuthStrategy):
    """
    RFC 6749 client_credentials grant. Fetches a token lazily on first use
    and re-fetches once it's within `_EXPIRY_SKEW_SECONDS` of expiring.

    Not shared across processes: each Spark executor process that runs
    `.apply()` will fetch (at most) its own token once per lease.
    """

    _EXPIRY_SKEW_SECONDS = 30

    def __init__(
        self,
        token_url: str,
        client_id: str,
        client_secret: str,
        scope: str | None = None,
        audience: str | None = None,
        extra_params: dict | None = None,
        client_auth_mode: str = "basic",
        token_field: str = "access_token",
        expires_in_field: str = "expires_in",
        timeout: float = 30.0,
    ):
        self.token_url = token_url
        self.client_id = client_id
        self.client_secret = client_secret
        self.scope = scope
        self.audience = audience
        self.extra_params = extra_params or {}
        self.client_auth_mode = client_auth_mode
        self.token_field = token_field
        self.expires_in_field = expires_in_field
        self.timeout = timeout
        # Not pickled meaningfully across processes; each process starts empty.
        self._token: str | None = None
        self._expires_at: float = 0.0
        self._lock = threading.Lock()

    def __getstate__(self):
        state = self.__dict__.copy()
        state["_lock"] = None
        state["_token"] = None
        state["_expires_at"] = 0.0
        return state

    def __setstate__(self, state):
        self.__dict__.update(state)
        self._lock = threading.Lock()

    def _fetch_token(self) -> None:
        data = {"grant_type": "client_credentials"}
        if self.scope:
            data["scope"] = self.scope
        if self.audience:
            data["audience"] = self.audience
        data.update(self.extra_params)

        auth = None
        if self.client_auth_mode == "basic":
            auth = (self.client_id, self.client_secret)
        else:
            data["client_id"] = self.client_id
            data["client_secret"] = self.client_secret

        resp = httpx.post(self.token_url, data=data, auth=auth, timeout=self.timeout)
        resp.raise_for_status()
        body = resp.json()

        token = body.get(self.token_field)
        if not token:
            raise ConfigError(
                f"OAuth2 token response did not contain field '{self.token_field}': {body!r}"
            )
        expires_in = body.get(self.expires_in_field, 3600)
        self._token = token
        self._expires_at = time.monotonic() + float(expires_in) - self._EXPIRY_SKEW_SECONDS

    def _get_token(self) -> str:
        with self._lock:
            if self._token is None or time.monotonic() >= self._expires_at:
                self._fetch_token()
            assert self._token is not None  # set by _fetch_token or it raised
            return self._token

    def apply(self, headers: dict, params: dict) -> tuple:
        headers = dict(headers)
        headers["Authorization"] = f"Bearer {self._get_token()}"
        return headers, dict(params)


def build_auth_strategy(auth_config: AuthConfig) -> AuthStrategy:
    t = auth_config.auth_type
    if t == "none":
        return NoAuth()
    if t == "basic":
        assert auth_config.username is not None and auth_config.password is not None
        return BasicAuth(auth_config.username, auth_config.password)
    if t == "bearer":
        assert auth_config.token is not None
        return BearerTokenAuth(auth_config.token)
    if t == "api_key":
        assert auth_config.api_key_value is not None
        return ApiKeyAuth(
            auth_config.api_key_value, auth_config.api_key_name, auth_config.api_key_location
        )
    if t == "header":
        return HeaderAuth(auth_config.headers)
    if t == "oauth2_client_credentials":
        # These are all enforced by parse_config, as are the asserts above.
        assert auth_config.oauth_token_url is not None
        assert auth_config.oauth_client_id is not None
        assert auth_config.oauth_client_secret is not None
        return OAuth2ClientCredentialsAuth(
            token_url=auth_config.oauth_token_url,
            client_id=auth_config.oauth_client_id,
            client_secret=auth_config.oauth_client_secret,
            scope=auth_config.oauth_scope,
            audience=auth_config.oauth_audience,
            extra_params=auth_config.oauth_extra_params,
            client_auth_mode=auth_config.oauth_client_auth_mode,
            token_field=auth_config.oauth_token_field,
            expires_in_field=auth_config.oauth_expires_in_field,
        )
    raise ConfigError(f"Unknown auth_type: {t!r}")
