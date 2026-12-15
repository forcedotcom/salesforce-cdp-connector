"""
Salesforce Data Cloud Python Driver - DB-API 2.0 compliant driver.

This package provides a Python database driver for querying Salesforce Data Cloud
using the Query API. It follows the Python DB-API 2.0 specification (PEP 249).

Basic usage:
    import salesforce_datacloud_connector as sfdc

    conn = sfdc.connect(
        login_url="https://login.salesforce.com",
        auth_type="username_password",
        username="user@example.com",
        password="password",
        client_id="client_id",
        client_secret="client_secret"
    )

    cursor = conn.cursor()
    cursor.execute("SELECT Id, Name FROM Account WHERE Status = :status", {"status": "Active"})

    for row in cursor:
        print(row)

    conn.close()
"""

import os
from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as _pkg_version
from typing import Dict, Optional, Union

# DB-API 2.0 module globals
apilevel = "2.0"  # DB-API specification version
threadsafety = 2  # Threads may share the module and connections, but not cursors
paramstyle = "named"  # Named parameter style (:param)

# Import and expose exceptions
from .exceptions import (
    DataError,
    DatabaseError,
    Error,
    IntegrityError,
    InterfaceError,
    InternalError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    Warning,
)

# Import and expose type objects
from .types import BINARY, DATETIME, NUMBER, ROWID, STRING

# Import and expose metadata structures
from .metadata import DataCloudTable, Field

# Import and expose query status structure (used by Cursor.get_query_status)
from .api.models import QueryStatus
from ._arrow import ArrowBatchReader

# Import connection
from .api.client import build_user_agent
from .connection import Connection

# Import authenticators
from .auth.oauth import (
    ClientCredentialsAuthenticator,
    JWTAuthenticator,
    RefreshTokenAuthenticator,
    SfCliAuthenticator,
    UsernamePasswordAuthenticator,
)

# Import token exchanger
from .http_options import HttpOptions
from .auth.direct_token import DirectCdpTokenProvider
from .auth.token_exchanger import DataCloudTokenExchanger
from .api.protocol import QueryClient
from .api.query_service_client import QueryServiceClient


def connect_local(
    endpoint: str,
    tenant_id: str,
    *,
    user_id: str = "tester",
    dataspace: Optional[str] = None,
    databases: Optional[list] = None,
    workload: Optional[str] = None,
    user_agent: Optional[str] = None,
    query_settings: Optional[Dict[str, str]] = None,
    http: Optional[HttpOptions] = None,
) -> Connection:
    """
    Connect to a Query Service reached directly, with no login or gateway.

    For a Query Service running locally (e.g. in front of a local hyperd) that
    trusts the tenant and user headers instead of a bearer token.

    Args:
        endpoint: Base URL with an explicit scheme, e.g. "http://localhost:8080"
        tenant_id: Tenant id, e.g. "a360/<env>/<uuid>"
        user_id: User id sent with each request (default "tester")
        dataspace: Data space name (default "default")
        databases: Databases to attach to Hyper, e.g. [{"path": "/tmp/x.hyper", "alias": "x"}]
    """
    client = QueryServiceClient(
        endpoint,
        tenant_id,
        user_id,
        databases,
        dataspace=dataspace,
        workload=workload,
        user_agent=user_agent,
        query_settings=query_settings,
        http=http,
    )
    return Connection(client=client, dataspace=dataspace, workload=workload, user_agent=user_agent)


def _check_header_option(name: str, value: Optional[str]) -> None:
    """Reject a header-bound option at connect() instead of on the first request."""
    if value is None:
        return
    if not isinstance(value, str):
        raise ValueError(f"{name} must be a string, got {type(value).__name__}")
    if not value.isascii() or any(ord(c) < 32 or ord(c) == 127 for c in value):
        raise ValueError(f"{name} must contain only printable ASCII characters")


def connect(
    login_url: str = "https://login.salesforce.com",
    auth_type: str = "username_password",
    username: Optional[str] = None,
    password: Optional[str] = None,
    client_id: Optional[str] = None,
    client_secret: Optional[str] = None,
    jwt_private_key: Optional[Union[str, bytes, os.PathLike]] = None,
    refresh_token: Optional[str] = None,
    dataspace: Optional[str] = None,
    workload: Optional[str] = None,
    target_org: Optional[str] = None,
    user_agent: Optional[str] = None,
    query_settings: Optional[Dict[str, str]] = None,
    cdp_token: Optional[str] = None,
    tenant_endpoint: Optional[str] = None,
    timeout: float = HttpOptions.DEFAULT_TIMEOUT_SECONDS,
) -> Connection:
    """
    Create a connection to Salesforce Data Cloud.

    This is the primary entry point for the driver. It creates and configures
    an appropriate OAuth authenticator based on the auth_type, then returns
    a Connection instance.

    Args:
        login_url: Salesforce login URL (default: "https://login.salesforce.com")
                  Use "https://test.salesforce.com" for sandboxes
        auth_type: Authentication type - "username_password", "jwt", "refresh_token",
                   "client_credentials", "sf_cli", or "cdp_token"
        username: Salesforce username (required for username_password and jwt)
        password: Salesforce password (required for username_password)
        client_id: Connected app client ID (required for all auth types except sf_cli)
        client_secret: Connected app client secret (required for username_password and refresh_token)
        jwt_private_key: RSA private key for the JWT flow (required for jwt): PEM
            text or bytes, or a path to a PEM file. Validated before any network I/O.
        refresh_token: OAuth refresh token (required for refresh_token)
        dataspace: Data space name (default: "default")
        workload: Optional workload name for logging/debugging
        target_org: Org alias or username for the sf_cli auth type. If omitted,
                    the Salesforce CLI's own default org is used.
        cdp_token: Data Cloud (CDP) access token for the cdp_token auth type, a JWT
                   with an ``exp`` claim. Skips OAuth login and token exchange;
                   the token cannot be refreshed, so once it expires the
                   connection fails and a new one must be created.
        tenant_endpoint: Data Cloud tenant endpoint for the cdp_token auth type
                   (e.g. "tenant.c360a.salesforce.com"; scheme optional).
        user_agent: Optional caller identifier appended to the driver's
                    User-Agent header (e.g. "my-app/1.0"). The header sent is
                    "salesforce-cdp-connector/{version} {user_agent}".
        query_settings: Connection-wide default query settings (e.g. {"time_zone": "UTC"}),
            merged into every cursor.execute() call on this connection. See
            https://tableau.github.io/hyper-db/docs/hyper-api/connection#connection-settings
        timeout: Per-request HTTP timeout in seconds, applied to every call the
            connection makes (login, token exchange, query submission, status
            polls and row fetches). Default 300 (5 minutes). The server may
            hold the query request for about a minute before answering, so keep
            this well above that; raise it for slow networks or very large
            results. A timeout is raised as OperationalError; the query is not
            resubmitted.


    Returns:
        Connection instance

    Raises:
        ValueError: If required parameters are missing for the selected auth type,
            if timeout is not positive, or if user_agent or workload is not a
            printable ASCII string
        OperationalError: If authentication fails

    Examples:
        # Username/Password authentication
        conn = connect(
            login_url="https://login.salesforce.com",
            auth_type="username_password",
            username="user@example.com",
            password="password123",
            client_id="3MVG9...",
            client_secret="secret123"
        )

        # JWT authentication
        conn = connect(
            login_url="https://login.salesforce.com",
            auth_type="jwt",
            username="user@example.com",
            client_id="3MVG9...",
            jwt_private_key=open("private.pem").read()
        )

        # Refresh token authentication
        conn = connect(
            login_url="https://login.salesforce.com",
            auth_type="refresh_token",
            client_id="3MVG9...",
            client_secret="secret123",
            refresh_token="refresh_token_here"
        )
    """
    _check_header_option("user_agent", user_agent)
    _check_header_option("workload", workload)

    # One Session (and one timeout) shared by the OAuth, token-exchange and query calls.
    http = HttpOptions(timeout=timeout)
    # Token requests identify the driver the same way query requests do.
    http.session.headers["User-Agent"] = build_user_agent(user_agent)

    # A pre-minted CDP token needs no authenticator or token exchange.
    if auth_type == "cdp_token":
        if not all([cdp_token, tenant_endpoint]):
            raise ValueError("cdp_token auth requires: cdp_token, tenant_endpoint")
        return Connection(
            DirectCdpTokenProvider(cdp_token, tenant_endpoint),
            dataspace=dataspace,
            workload=workload,
            user_agent=user_agent,
            query_settings=query_settings,
            http=http,
        )

    # Validate and create authenticator based on auth_type
    if auth_type == "username_password":
        if not all([username, password, client_id, client_secret]):
            raise ValueError("username_password auth requires: username, password, client_id, client_secret")
        authenticator = UsernamePasswordAuthenticator(
            login_url=login_url,
            username=username,
            password=password,
            client_id=client_id,
            client_secret=client_secret,
            http=http,
        )

    elif auth_type == "jwt":
        if not all([username, client_id, jwt_private_key]):
            raise ValueError("jwt auth requires: username, client_id, jwt_private_key")
        if client_secret:
            raise ValueError(
                "client_secret is not allowed for jwt auth: the JWT bearer flow does not use a client secret"
            )
        authenticator = JWTAuthenticator(
            login_url=login_url,
            client_id=client_id,
            username=username,
            jwt_private_key=jwt_private_key,
            http=http,
        )

    elif auth_type == "refresh_token":
        if not all([client_id, client_secret, refresh_token]):
            raise ValueError("refresh_token auth requires: client_id, client_secret, refresh_token")
        authenticator = RefreshTokenAuthenticator(
            login_url=login_url,
            client_id=client_id,
            client_secret=client_secret,
            refresh_token=refresh_token,
            http=http,
        )

    elif auth_type == "client_credentials":
        if not all([client_id, client_secret]):
            raise ValueError("client_credentials auth requires: client_id, client_secret")
        authenticator = ClientCredentialsAuthenticator(
            login_url=login_url,
            client_id=client_id,
            client_secret=client_secret,
            http=http,
        )

    elif auth_type == "sf_cli":
        authenticator = SfCliAuthenticator(target_org=target_org)

    else:
        raise ValueError(
            f"Invalid auth_type: {auth_type}. "
            f"Must be 'username_password', 'jwt', 'refresh_token', 'client_credentials', 'sf_cli', or 'cdp_token'"
        )

    # Wrap authenticator in token exchanger for CDP token + tenant endpoint
    exchanger = DataCloudTokenExchanger(
        core_authenticator=authenticator,
        dataspace=dataspace,
        http=http,
    )

    # Create and return connection with exchanger
    return Connection(
        exchanger,
        dataspace=dataspace,
        workload=workload,
        user_agent=user_agent,
        query_settings=query_settings,
        http=http,
    )


# Public API
__all__ = [
    # DB-API 2.0 globals
    "apilevel",
    "threadsafety",
    "paramstyle",
    # Connection factory
    "connect",
    "connect_local",
    "Connection",
    "QueryClient",
    "QueryServiceClient",
    # Exceptions
    "Error",
    "Warning",
    "InterfaceError",
    "DatabaseError",
    "DataError",
    "OperationalError",
    "IntegrityError",
    "InternalError",
    "ProgrammingError",
    "NotSupportedError",
    # Type objects
    "STRING",
    "BINARY",
    "NUMBER",
    "DATETIME",
    "ROWID",
    # Metadata structures
    "DataCloudTable",
    "Field",
    # Query status structure
    "QueryStatus",
    "ArrowBatchReader",
    # Authenticators (advanced usage)
    "UsernamePasswordAuthenticator",
    "JWTAuthenticator",
    "RefreshTokenAuthenticator",
    "ClientCredentialsAuthenticator",
    "SfCliAuthenticator",
    "DataCloudTokenExchanger",
    "DirectCdpTokenProvider",
]

# Package metadata
try:
    __version__ = _pkg_version("salesforce-datacloud-connector")
except PackageNotFoundError:  # running from a source tree that was never installed
    __version__ = "0+unknown"
