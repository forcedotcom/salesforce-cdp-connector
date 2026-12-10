"""
Tests for DB-API 2.0 Connection.
"""

import json as jsonlib
import threading
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock, patch

import pyarrow as pa
import pytest
import responses

import salesforce_datacloud_connector as sfdc
from tests._arrow_fixtures import build_arrow_ipc_bytes
from tests._keys import TEST_RSA_PRIVATE_KEY_PEM
from salesforce_datacloud_connector.connection import Connection
from salesforce_datacloud_connector.cursor import Cursor
from salesforce_datacloud_connector.exceptions import InterfaceError, ProgrammingError


def create_mock_token_provider():
    """Create a mock token provider for testing."""
    provider = Mock()
    provider.get_tenant_endpoint.return_value = "https://test.c360a.salesforce.com"
    provider.get_cdp_token.return_value = "mock_cdp_token"
    return provider


def test_connection_initialization():
    """Test connection initialization."""
    auth = create_mock_token_provider()
    conn = Connection(auth, dataspace="test_space", workload="test_workload")

    assert not conn.closed
    assert conn.dataspace == "test_space"
    assert conn.workload == "test_workload"


def test_create_cursor():
    """Test creating a cursor from connection."""
    auth = create_mock_token_provider()
    conn = Connection(auth)

    cursor = conn.cursor()

    assert isinstance(cursor, Cursor)
    assert cursor._client is not None


def test_create_multiple_cursors():
    """Test creating multiple cursors from same connection."""
    auth = create_mock_token_provider()
    conn = Connection(auth)

    cursor1 = conn.cursor()
    cursor2 = conn.cursor()

    assert cursor1 is not cursor2
    assert isinstance(cursor1, Cursor)
    assert isinstance(cursor2, Cursor)


def test_threads_share_connection_with_separate_cursors():
    """Concurrent queries on one connection keep each cursor's rows separate."""
    assert sfdc.threadsafety == 2
    conn = Connection(create_mock_token_provider())
    requests_started = threading.Barrier(8)

    def fake_request(method, url, headers=None, params=None, json=None, timeout=None):
        requests_started.wait(timeout=5)
        marker = json["sql"].split("'")[1]
        response = Mock(ok=True, status_code=200, text="")
        response.content = build_arrow_ipc_bytes([pa.field("m", pa.string(), nullable=True)], [(marker,)])
        response.headers = {
            "x-hyperdb-status": jsonlib.dumps(
                {
                    "queryId": f"query_{marker}",
                    "completionStatus": "RESULTS_PRODUCED",
                    "progress": 1.0,
                    "rowCount": 1,
                    "chunkCount": 1,
                }
            )
        }
        return response

    def run_query(i):
        cursor = conn.cursor()
        try:
            cursor.execute(f"SELECT '{i}' AS m")
            return cursor.fetchall()
        finally:
            cursor.close()

    with patch("requests.Session.request", side_effect=fake_request):
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(run_query, range(8)))

    assert results == [[(str(i),)] for i in range(8)]


def test_close_connection():
    """Test closing a connection."""
    auth = create_mock_token_provider()
    conn = Connection(auth)

    assert not conn.closed

    conn.close()

    assert conn.closed


def test_operations_after_close():
    """Test that operations fail after connection is closed."""
    auth = create_mock_token_provider()
    conn = Connection(auth)

    conn.close()

    with pytest.raises(InterfaceError):
        conn.cursor()

    with pytest.raises(InterfaceError):
        conn.commit()

    with pytest.raises(InterfaceError):
        conn.rollback()


def test_commit_noop():
    """Test that commit() is a no-op for read-only driver."""
    auth = create_mock_token_provider()
    conn = Connection(auth)

    # Should not raise
    conn.commit()


def test_rollback_noop():
    """Test that rollback() is a no-op for read-only driver."""
    auth = create_mock_token_provider()
    conn = Connection(auth)

    # Should not raise
    conn.rollback()


def test_context_manager():
    """Test connection as context manager."""
    auth = create_mock_token_provider()

    with Connection(auth) as conn:
        assert not conn.closed
        cursor = conn.cursor()
        assert isinstance(cursor, Cursor)

    # Connection should be closed after exiting context
    assert conn.closed


def test_context_manager_with_exception():
    """Test that connection is closed even if exception occurs."""
    auth = create_mock_token_provider()

    try:
        with Connection(auth) as conn:
            assert not conn.closed
            raise ValueError("Test exception")
    except ValueError:
        pass

    assert conn.closed


def test_multiple_close_calls():
    """Test that multiple close() calls are safe."""
    auth = create_mock_token_provider()
    conn = Connection(auth)

    conn.close()
    assert conn.closed

    # Second close should be safe
    conn.close()
    assert conn.closed


def test_dataspace_property():
    """Test dataspace property."""
    auth = create_mock_token_provider()
    conn = Connection(auth, dataspace="custom_space")

    assert conn.dataspace == "custom_space"


def test_workload_property():
    """Test workload property."""
    auth = create_mock_token_provider()
    conn = Connection(auth, workload="my_app")

    assert conn.workload == "my_app"


def test_default_dataspace():
    """Test default dataspace is None (server applies the org default)."""
    auth = create_mock_token_provider()
    conn = Connection(auth)

    # When no dataspace is supplied the connector forwards None to the API
    # client, which lets the server apply the org's default dataspace.
    assert conn.dataspace is None


def test_no_workload_by_default():
    """Test that workload is None by default."""
    auth = create_mock_token_provider()
    conn = Connection(auth)

    assert conn.workload is None


def test_user_agent_flows_to_client():
    """A user_agent passed to Connection is forwarded to the API client so it
    can be appended to the driver's User-Agent header."""
    auth = create_mock_token_provider()
    conn = Connection(auth, user_agent="my-app/1.0")

    assert conn.user_agent == "my-app/1.0"
    assert conn._client.user_agent == "my-app/1.0"


def test_no_user_agent_by_default():
    """Test that user_agent is None by default."""
    auth = create_mock_token_provider()
    conn = Connection(auth)

    assert conn.user_agent is None
    assert conn._client.user_agent is None


def test_connection_passes_query_settings_to_client():
    """Connection(query_settings=...) configures connection-wide default settings
    on the API client, applied to every query on this connection."""
    auth = create_mock_token_provider()
    conn = Connection(auth, query_settings={"time_zone": "UTC"})

    assert conn._client.default_settings == {"time_zone": "UTC"}


def test_connect_wires_token_exchanger():
    """Test that connect() creates DataCloudTokenExchanger and passes it to Connection."""
    from unittest.mock import patch
    import salesforce_datacloud_connector as sfdc
    from salesforce_datacloud_connector.auth.token_exchanger import DataCloudTokenExchanger
    from salesforce_datacloud_connector.auth.oauth import JWTAuthenticator

    # Mock the JWT authenticator's token fetch and the exchange.
    with patch.object(
        JWTAuthenticator, "_fetch_new_token", return_value=("core_token", 7200, "https://test.salesforce.com")
    ), patch.object(
        DataCloudTokenExchanger,
        "_exchange_token",
        return_value=("cdp_token", 7200, "https://tenant.c360a.salesforce.com"),
    ):
        # Create connection via connect()
        conn = sfdc.connect(
            login_url="https://login.salesforce.com",
            auth_type="jwt",
            username="test@example.com",
            client_id="test_client_id",
            jwt_private_key=TEST_RSA_PRIVATE_KEY_PEM,
            dataspace="test_ds",
            workload="test_workload",
        )

        # Verify connection is created
        assert conn is not None
        assert isinstance(conn, sfdc.Connection)

        # Verify the client has the correct tenant endpoint (from CDP exchange)
        assert conn._client.tenant_endpoint == "https://tenant.c360a.salesforce.com"

        # Verify token provider is DataCloudTokenExchanger
        assert isinstance(conn._token_provider, DataCloudTokenExchanger)

        conn.close()


def test_connect_wires_client_credentials():
    """Test that connect(auth_type='client_credentials') composes the client-credentials
    authenticator → DataCloudTokenExchanger → Connection (GA go-forward path)."""
    from unittest.mock import patch
    import salesforce_datacloud_connector as sfdc
    from salesforce_datacloud_connector.auth.token_exchanger import DataCloudTokenExchanger
    from salesforce_datacloud_connector.auth.oauth import ClientCredentialsAuthenticator

    # Mock the client-credentials authenticator's token fetch (no user/JWT needed).
    with patch.object(
        ClientCredentialsAuthenticator,
        "_fetch_new_token",
        return_value=("core_token", 7200, "https://test.salesforce.com"),
    ), patch.object(
        DataCloudTokenExchanger,
        "_exchange_token",
        return_value=("cdp_token", 7200, "https://tenant.c360a.salesforce.com"),
    ):
        conn = sfdc.connect(
            login_url="https://login.salesforce.com",
            auth_type="client_credentials",
            client_id="test_client_id",
            client_secret="test_client_secret",
            dataspace="test_ds",
            workload="test_workload",
        )

        assert conn is not None
        assert isinstance(conn, sfdc.Connection)
        # Composed authenticator is the client-credentials flow
        assert isinstance(conn._token_provider._core_authenticator, ClientCredentialsAuthenticator)
        # Tenant endpoint flows through from the CDP exchange
        assert conn._client.tenant_endpoint == "https://tenant.c360a.salesforce.com"
        assert isinstance(conn._token_provider, DataCloudTokenExchanger)

        conn.close()


def test_connect_wires_user_agent():
    """connect(user_agent=...) flows the caller identifier all the way to the
    API client."""
    from unittest.mock import patch
    import salesforce_datacloud_connector as sfdc
    from salesforce_datacloud_connector.auth.token_exchanger import DataCloudTokenExchanger
    from salesforce_datacloud_connector.auth.oauth import ClientCredentialsAuthenticator

    with patch.object(
        ClientCredentialsAuthenticator,
        "_fetch_new_token",
        return_value=("core_token", 7200, "https://test.salesforce.com"),
    ), patch.object(
        DataCloudTokenExchanger,
        "_exchange_token",
        return_value=("cdp_token", 7200, "https://tenant.c360a.salesforce.com"),
    ):
        conn = sfdc.connect(
            login_url="https://login.salesforce.com",
            auth_type="client_credentials",
            client_id="test_client_id",
            client_secret="test_client_secret",
            user_agent="my-app/1.0",
        )

        assert conn.user_agent == "my-app/1.0"
        assert conn._client.user_agent == "my-app/1.0"

        conn.close()


@pytest.mark.parametrize(
    "user_agent, expected_suffix",
    [(None, ""), ("my-app/1.0", " my-app/1.0")],
)
@responses.activate
def test_connect_sends_user_agent_on_token_requests(user_agent, expected_suffix):
    """The OAuth and token-exchange requests carry the same User-Agent as
    query requests, including the caller's user_agent."""
    import salesforce_datacloud_connector as sfdc
    from salesforce_datacloud_connector import __version__

    responses.post(
        "https://login.salesforce.com/services/oauth2/token",
        json={"access_token": "core", "instance_url": "https://org.my.salesforce.com", "expires_in": 7200},
    )
    responses.post(
        "https://org.my.salesforce.com/services/a360/token",
        json={"access_token": "cdp", "instance_url": "tenant.c360a.salesforce.com", "expires_in": 7200},
    )

    conn = sfdc.connect(
        login_url="https://login.salesforce.com",
        auth_type="client_credentials",
        client_id="id",
        client_secret="secret",
        user_agent=user_agent,
    )
    conn.close()

    assert len(responses.calls) == 2
    for call in responses.calls:
        assert call.request.headers["User-Agent"] == f"salesforce-cdp-connector/{__version__}{expected_suffix}"


def test_connect_passes_query_settings():
    """connect(query_settings=...) flows through Connection to the API client's
    connection-level default settings."""
    from unittest.mock import patch
    import salesforce_datacloud_connector as sfdc
    from salesforce_datacloud_connector.auth.token_exchanger import DataCloudTokenExchanger
    from salesforce_datacloud_connector.auth.oauth import JWTAuthenticator

    with patch.object(
        JWTAuthenticator, "_fetch_new_token", return_value=("core_token", 7200, "https://test.salesforce.com")
    ), patch.object(
        DataCloudTokenExchanger,
        "_exchange_token",
        return_value=("cdp_token", 7200, "https://tenant.c360a.salesforce.com"),
    ):
        conn = sfdc.connect(
            login_url="https://login.salesforce.com",
            auth_type="jwt",
            username="test@example.com",
            client_id="test_client_id",
            jwt_private_key=TEST_RSA_PRIVATE_KEY_PEM,
            query_settings={"time_zone": "UTC"},
        )

        assert conn._client.default_settings == {"time_zone": "UTC"}

        conn.close()


def test_connect_client_credentials_requires_secret():
    """connect(auth_type='client_credentials') must reject missing client_secret."""
    import pytest
    import salesforce_datacloud_connector as sfdc

    with pytest.raises(ValueError, match="client_credentials auth requires"):
        sfdc.connect(
            login_url="https://login.salesforce.com",
            auth_type="client_credentials",
            client_id="test_client_id",
            # client_secret intentionally omitted
        )


def test_connect_rejects_output_format_keyword():
    """output_format was removed: connect() always uses Arrow, so passing it
    (even the former default "arrow") is a TypeError before any network I/O."""
    from salesforce_datacloud_connector.auth.oauth import UsernamePasswordAuthenticator

    with patch.object(
        UsernamePasswordAuthenticator,
        "_fetch_new_token",
        side_effect=AssertionError("authenticator must not be reached"),
    ):
        with pytest.raises(TypeError, match="output_format"):
            sfdc.connect(
                login_url="https://login.salesforce.com",
                auth_type="username_password",
                username="user@example.com",
                password="password",
                client_id="client_id",
                client_secret="client_secret",
                output_format="arrow",
            )


def test_connection_rejects_output_format_keyword():
    """Connection no longer accepts an output_format argument."""
    with pytest.raises(TypeError, match="output_format"):
        Connection(create_mock_token_provider(), output_format="arrow")


def test_connect_positional_args_backward_compatible():
    """connect()'s pre-target_org positional parameter order (…, dataspace,
    workload) must still bind correctly — target_org must not shift dataspace
    and workload out of their original positions for existing positional
    callers."""
    from unittest.mock import patch
    import salesforce_datacloud_connector as sfdc
    from salesforce_datacloud_connector.auth.token_exchanger import DataCloudTokenExchanger
    from salesforce_datacloud_connector.auth.oauth import ClientCredentialsAuthenticator

    with patch.object(
        ClientCredentialsAuthenticator,
        "_fetch_new_token",
        return_value=("core_token", 7200, "https://test.salesforce.com"),
    ), patch.object(
        DataCloudTokenExchanger,
        "_exchange_token",
        return_value=("cdp_token", 7200, "https://tenant.c360a.salesforce.com"),
    ):
        conn = sfdc.connect(
            "https://login.salesforce.com",  # login_url
            "client_credentials",  # auth_type
            None,  # username
            None,  # password
            "test_client_id",  # client_id
            "test_client_secret",  # client_secret
            None,  # jwt_private_key
            None,  # refresh_token
            "test_ds",  # dataspace
            "test_workload",  # workload
        )

        assert conn.dataspace == "test_ds"
        assert conn.workload == "test_workload"

        conn.close()


def test_connect_wires_sf_cli():
    """connect(auth_type='sf_cli') composes SfCliAuthenticator → DataCloudTokenExchanger
    → Connection, with no connected-app credentials required (local/dev flow)."""
    from unittest.mock import patch
    import salesforce_datacloud_connector as sfdc
    from salesforce_datacloud_connector.auth.token_exchanger import DataCloudTokenExchanger
    from salesforce_datacloud_connector.auth.oauth import SfCliAuthenticator

    with patch.object(
        SfCliAuthenticator, "_fetch_new_token", return_value=("core_token", 7200, "https://test.salesforce.com")
    ), patch.object(
        DataCloudTokenExchanger,
        "_exchange_token",
        return_value=("cdp_token", 7200, "https://tenant.c360a.salesforce.com"),
    ):
        conn = sfdc.connect(
            auth_type="sf_cli",
            target_org="my-alias",
            dataspace="test_ds",
            workload="test_workload",
        )

        assert conn is not None
        assert isinstance(conn, sfdc.Connection)
        authenticator = conn._token_provider._core_authenticator
        assert isinstance(authenticator, SfCliAuthenticator)
        assert authenticator.target_org == "my-alias"
        assert conn._client.tenant_endpoint == "https://tenant.c360a.salesforce.com"

        conn.close()


def test_close_invalidates_existing_cursors():
    """After conn.close(), cursors created earlier raise InterfaceError instead of running queries."""
    conn = Connection(create_mock_token_provider())
    cursor = conn.cursor()

    conn.close()

    with patch.object(conn._client, "execute_query") as execute_query:
        with pytest.raises(InterfaceError):
            cursor.execute("SELECT 1")
        execute_query.assert_not_called()
    with pytest.raises(InterfaceError):
        cursor.fetchall()


def test_close_closes_http_session_it_created():
    """The driver-created requests.Session is closed with the connection, releasing its sockets."""
    conn = Connection(create_mock_token_provider())
    session = conn._client._http.session

    with patch.object(session, "close", wraps=session.close) as close:
        conn.close()
        conn.close()  # idempotent
    close.assert_called_once_with()


def test_close_leaves_caller_supplied_session_open():
    """A session passed in by the caller belongs to the caller and may be shared; it is not closed."""
    import requests

    from salesforce_datacloud_connector.http_options import HttpOptions

    session = requests.Session()
    conn = Connection(create_mock_token_provider(), http=HttpOptions(session=session))

    with patch.object(session, "close") as close:
        conn.close()
    close.assert_not_called()


def test_closed_cursors_are_not_kept_alive_by_the_connection():
    """The connection must not hold strong references to cursors that went out of scope."""
    import gc

    conn = Connection(create_mock_token_provider())
    conn.cursor()
    gc.collect()
    assert len(conn._cursors) == 0
    conn.close()


def test_get_table_metadata_conflicting_schema_raises():
    """A dotted name and a different schema= must not silently pick the dotted schema."""
    conn = Connection(create_mock_token_provider())
    with patch("salesforce_datacloud_connector._metadata_pg.get_table_metadata_pg") as lookup:
        with pytest.raises(ProgrammingError, match="Conflicting schemas"):
            conn.get_table_metadata("public.commerce_account__dll", schema="nosuch")
    lookup.assert_not_called()
    conn.close()


@pytest.mark.parametrize(
    "table_name, schema, expected_schema, expected_table",
    [
        ("public.commerce_account__dll", "public", "public", "commerce_account__dll"),
        ("public.commerce_account__dll", None, "public", "commerce_account__dll"),
        ("commerce_account__dll", "public", "public", "commerce_account__dll"),
        ("commerce_account__dll", None, None, "commerce_account__dll"),
    ],
)
def test_get_table_metadata_schema_resolution(table_name, schema, expected_schema, expected_table):
    """Non-conflicting combinations of a dotted name and schema= still resolve as before."""
    conn = Connection(create_mock_token_provider())
    with patch("salesforce_datacloud_connector._metadata_pg.get_table_metadata_pg") as lookup:
        conn.get_table_metadata(table_name, schema=schema)
    assert lookup.call_args.kwargs["schema"] == expected_schema
    assert lookup.call_args.kwargs["table_name"] == expected_table
    conn.close()


@pytest.mark.parametrize("option", ["user_agent", "workload"])
@pytest.mark.parametrize("value", [123, b"app", "bad\nvalue", "bad\x00value", "caf\u00e9", "\u65e5\u672c"])
def test_connect_rejects_invalid_header_options_before_any_request(option, value):
    """A value that cannot go in an HTTP header fails at connect(), before auth or any request."""
    with pytest.raises(ValueError, match=option):
        sfdc.connect(auth_type="cdp_token", cdp_token="t", tenant_endpoint="tenant.example.com", **{option: value})
