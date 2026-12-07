"""
Data Cloud token exchanger (core token → CDP token).

Wraps any OAuthAuthenticator and exchanges Salesforce core tokens for
Data Cloud (CDP) tokens via the /services/a360/token endpoint.
"""

from __future__ import annotations

import threading
import time
from typing import Optional

from ..exceptions import OperationalError
from ..http_options import HttpOptions
from ._http import RetryConfig, post_with_retry
from .oauth import OAuthAuthenticator


class DataCloudTokenExchanger:
    """
    Exchanges Salesforce core tokens for Data Cloud CDP tokens.

    Wraps any OAuthAuthenticator instance and handles the token exchange flow:
    1. Fetch a fresh core token from authenticator (no core-token caching)
    2. POST to /services/a360/token with core token
    3. Cache CDP token until it expires (no refresh buffer, matches JDBC's
       DataCloudToken.isAlive())

    The CDP token exchange returns the Data Cloud tenant endpoint, which is
    different from the Salesforce instance URL.
    """

    # Token exchange grant type (from v1 precedent)
    CDP_GRANT_TYPE = "urn:salesforce:grant-type:external:cdp"
    CDP_SUBJECT_TOKEN_TYPE = "urn:ietf:params:oauth:token-type:access_token"

    def __init__(
        self,
        core_authenticator: OAuthAuthenticator,
        dataspace: Optional[str] = None,
        retry: Optional[RetryConfig] = None,
        http: Optional[HttpOptions] = None,
    ):
        """
        Initialize the CDP token exchanger.

        Args:
            core_authenticator: An OAuthAuthenticator instance that provides core tokens
            dataspace: Data space name to pass to the exchange endpoint (optional)
            retry: Retry policy for transient (5xx/429/network) exchange failures.
                   Defaults to 3 retries with 1-30s backoff.
            http: Transport options (session, timeout, TLS verification, proxies)
        """
        self._retry = retry
        self._http = http or HttpOptions()
        self._core_authenticator = core_authenticator
        self._dataspace = dataspace
        self._cached_cdp_token: Optional[str] = None
        self._token_expiry: Optional[float] = None
        self._tenant_endpoint: Optional[str] = None
        # A Connection shares this exchanger across cursors and threads.
        self._lock = threading.Lock()

    def get_cdp_token(self) -> str:
        """
        Get a valid CDP token, using cache or exchanging a new one if needed.

        Mirrors JDBC's DataCloudToken.isAlive(): the cached token is used while
        current_time <= expiry, with no refresh buffer. On a miss, a fresh core
        token is fetched (the core authenticator never caches) and exchanged.

        Returns:
            Valid CDP access token

        Raises:
            OperationalError: If token exchange fails
        """
        with self._lock:
            return self._get_cdp_token_locked()

    def _get_cdp_token_locked(self) -> str:
        """Read or refresh the cache while holding _lock."""
        current_time = time.time()

        # Check cache — alive until exact expiry, no buffer.
        if self._cached_cdp_token is not None and self._token_expiry is not None and current_time <= self._token_expiry:
            return self._cached_cdp_token

        # Exchange a fresh core token for a CDP token
        core_token = self._core_authenticator.get_oauth_token()
        instance_url = self._core_authenticator.get_instance_url()

        cdp_token, expires_in, tenant_endpoint = self._exchange_token(instance_url, core_token)

        # Cache CDP token
        self._cached_cdp_token = cdp_token
        self._token_expiry = current_time + expires_in
        self._tenant_endpoint = tenant_endpoint

        return cdp_token

    def get_tenant_endpoint(self) -> str:
        """
        Get the Data Cloud tenant endpoint URL.

        The tenant endpoint is returned by the CDP token exchange and is used
        as the base URL for all off-core v3 API calls.

        Returns:
            Data Cloud tenant endpoint (e.g., "https://{tenant}.c360a.salesforce.com")

        Raises:
            OperationalError: If no token exchange has occurred yet
        """
        with self._lock:
            if self._tenant_endpoint is None:
                # Trigger exchange to get tenant endpoint.
                self._get_cdp_token_locked()

            if self._tenant_endpoint is None:
                raise OperationalError("Tenant endpoint not available from CDP token exchange")

            return self._tenant_endpoint

    def invalidate_token(self):
        """
        Invalidate the cached CDP token, forcing a re-exchange on next request.

        Note: This does NOT invalidate the core authenticator's token.
        """
        with self._lock:
            self._cached_cdp_token = None
            self._token_expiry = None

    def _exchange_token(self, instance_url: str, core_token: str) -> tuple[str, int, str]:
        """
        Exchange core token for CDP token via /services/a360/token.

        Args:
            instance_url: Salesforce instance URL (from core OAuth response)
            core_token: Core access token

        Returns:
            Tuple of (cdp_token, expires_in_seconds, tenant_endpoint)

        Raises:
            OperationalError: If exchange fails
        """
        exchange_url = f"{instance_url}/services/a360/token"

        # The core token goes in the form body, not the URL, so it can't leak
        # through exception messages or HTTP debug logs (matches JDBC).
        data = {
            "grant_type": self.CDP_GRANT_TYPE,
            "subject_token_type": self.CDP_SUBJECT_TOKEN_TYPE,
            "subject_token": core_token,
        }

        # Add dataspace if configured
        params = {"dataspace": self._dataspace} if self._dataspace else None

        try:
            token_data = post_with_retry(
                exchange_url,
                description="CDP token exchange failed",
                retry=self._retry,
                data=data,
                params=params,
                http=self._http,
            )
        except OperationalError as e:
            if "invalid_scope" in str(e):
                raise OperationalError(
                    f"{e}. The core token lacks the cdp_query_api scope. "
                    "For auth_type='sf_cli', re-login with "
                    "`sf org login web --scopes 'cdp_query_api api refresh_token'`; "
                    "otherwise grant cdp_query_api to the connected app.",
                    e.http_status,
                ) from e
            raise
        access_token = token_data.get("access_token")
        expires_in = token_data.get("expires_in")
        tenant_endpoint = token_data.get("instance_url")

        if not access_token:
            # The endpoint can answer HTTP 200 with an OAuth error body (e.g. an invalid dataspace)
            error = token_data.get("error")
            if error:
                description = token_data.get("error_description")
                detail = f"{error}: {description}" if description else str(error)
                raise OperationalError(f"CDP token exchange failed for dataspace {self._dataspace!r}: {detail}")
            raise OperationalError("No access_token in CDP token exchange response")

        if not expires_in:
            raise OperationalError("No expires_in in CDP token exchange response")

        if not tenant_endpoint:
            raise OperationalError("No instance_url in CDP token exchange response")

        # The a360 exchange returns the tenant endpoint as a bare host
        # (no scheme). On-core v1 prepends https:// at request time; we
        # normalize once here so the off-core client can build valid URLs.
        tenant_endpoint = self._normalize_endpoint(tenant_endpoint)

        return access_token, expires_in, tenant_endpoint

    @staticmethod
    def _normalize_endpoint(endpoint: str) -> str:
        """
        Ensure the tenant endpoint carries an explicit scheme.

        The /services/a360/token response returns instance_url as a bare host
        (e.g. "tenant.c360a.salesforce.com"). The off-core query client builds
        request URLs by string concatenation, so a missing scheme makes requests
        raise "No scheme supplied". Prepend https:// when absent; leave an
        existing http:// or https:// untouched (idempotent).

        Args:
            endpoint: Tenant endpoint as returned by the exchange (with or without scheme)

        Returns:
            Endpoint guaranteed to start with a scheme
        """
        if endpoint.startswith(("https://", "http://")):
            return endpoint
        return f"https://{endpoint}"
