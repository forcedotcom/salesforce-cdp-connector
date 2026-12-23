"""
Tests for Data Cloud Query API client.
"""

import json
from decimal import Decimal
from unittest.mock import patch

import pyarrow as pa
import pytest
import requests
import responses

from salesforce_datacloud_connector.api.client import DataCloudQueryClient
from salesforce_datacloud_connector.api.models import QueryStatus
from salesforce_datacloud_connector.exceptions import DatabaseError, OperationalError, ProgrammingError


from salesforce_datacloud_connector.exceptions import (
    DataError,
    Error,
    IntegrityError,
    InternalError,
    NotSupportedError,
)

from ._arrow_fixtures import build_arrow_ipc_bytes


_EMPTY_ARROW = build_arrow_ipc_bytes([pa.field("x", pa.int32(), nullable=True)], [])


def mock_token_getter():
    """Mock token getter for tests."""
    return "mock_token_12345"


@responses.activate
def test_execute_query_sync_v3():
    """Test executing a query that returns synchronous results (v3 API)."""
    status_header = {
        "queryId": "MTAuMjQuMTIzLjE5NDo3NDg0_cb6991ab",
        "completionStatus": "RESULTS_PRODUCED",
        "chunkCount": 1,
        "rowCount": 2,
        "progress": 1.0,
        "expirationTime": "2025-09-26T10:55:07.438Z",
        "executionStats": {"wallClockTime": 1.122854338, "rowsProcessed": 2},
    }

    responses.add(
        responses.POST,
        "https://test.c360a.salesforce.com/api/v3/query",
        body=build_arrow_ipc_bytes(
            [pa.field("name", pa.string(), nullable=True), pa.field("age", pa.decimal128(10, 0), nullable=False)],
            [("Alice", 30), ("Bob", 25)],
        ),
        headers={"x-hyperdb-status": json.dumps(status_header)},
        status=200,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )

    response = client.execute_query("SELECT name, age FROM users")

    assert len(response.data) == 2
    # execute_query returns the Arrow value as is; a scale-0 decimal column is a Decimal, not an int.
    # Compare the type too, since Decimal("30") == 30 would hide a change.
    assert response.data[0] == ("Alice", Decimal("30"))
    assert isinstance(response.data[0][1], Decimal)
    assert response.returned_rows == 2
    assert response.status.query_id == "MTAuMjQuMTIzLjE5NDo3NDg0_cb6991ab"
    assert response.status.is_complete()


@responses.activate
def test_execute_query_async_v3():
    """Test executing a query that returns async status (v3 API)."""
    status_header = {
        "queryId": "MTAuMjQuMTIzLjE5NDo3NDg0_cb6991ab-async",
        "completionStatus": "RUNNING_OR_UNSPECIFIED",
        "chunkCount": 0,
        "rowCount": 0,
        "progress": 0.5,
    }

    responses.add(
        responses.POST,
        "https://test.c360a.salesforce.com/api/v3/query",
        # Still running: QS sends a zero-length Arrow body until results exist
        body=b"",
        headers={"x-hyperdb-status": json.dumps(status_header)},
        status=200,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )

    response = client.execute_query("SELECT name FROM large_table")

    assert response.status.is_running()
    assert not response.status.is_complete()
    assert response.status.query_id == "MTAuMjQuMTIzLjE5NDo3NDg0_cb6991ab-async"
    assert response.status.completion_status == "RUNNING"  # normalized
    assert response.data is None or response.data == []


@responses.activate
def test_execute_query_with_parameters_v3():
    """Test executing a parameterized query (v3 API)."""

    def check_request(request):
        import json

        body = json.loads(request.body.decode("utf-8"))
        assert "parameters" in body
        assert len(body["parameters"]) == 1
        assert body["parameters"][0]["type"] == "varchar"
        assert body["parameters"][0]["value"] == "Active"
        # V3 does not include parameter names
        assert "name" not in body["parameters"][0]

        status_header = {
            "queryId": "q1",
            "completionStatus": "RESULTS_PRODUCED",
            "progress": 1.0,
            "rowCount": 0,
            "chunkCount": 0,
        }

        return (
            200,
            {"x-hyperdb-status": json.dumps(status_header)},
            _EMPTY_ARROW,
        )

    responses.add_callback(
        responses.POST,
        "https://test.c360a.salesforce.com/api/v3/query",
        callback=check_request,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )

    response = client.execute_query("SELECT * FROM users WHERE status = ?", parameters={"status": "Active"})

    assert response.status.query_id == "q1"


@responses.activate
def test_execute_query_includes_settings_in_request_body():
    """Per-call `settings` are forwarded as-is in the v3 request body's "settings" field."""

    def check_request(request):
        body = json.loads(request.body.decode("utf-8"))
        assert body["settings"] == {"time_zone": "UTC"}

        status_header = {
            "queryId": "q1",
            "completionStatus": "RESULTS_PRODUCED",
            "progress": 1.0,
            "rowCount": 0,
            "chunkCount": 0,
        }
        return (
            200,
            {"x-hyperdb-status": json.dumps(status_header)},
            _EMPTY_ARROW,
        )

    responses.add_callback(
        responses.POST,
        "https://test.c360a.salesforce.com/api/v3/query",
        callback=check_request,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )
    client.execute_query("SELECT 1", settings={"time_zone": "UTC"})


@responses.activate
def test_execute_query_merges_default_and_per_call_settings():
    """Connection-level default settings (from the constructor) merge with
    per-call settings; on key collision, the per-call value wins."""

    def check_request(request):
        body = json.loads(request.body.decode("utf-8"))
        assert body["settings"] == {"time_zone": "America/New_York", "lc_time": "en_US"}

        status_header = {
            "queryId": "q1",
            "completionStatus": "RESULTS_PRODUCED",
            "progress": 1.0,
            "rowCount": 0,
            "chunkCount": 0,
        }
        return (
            200,
            {"x-hyperdb-status": json.dumps(status_header)},
            _EMPTY_ARROW,
        )

    responses.add_callback(
        responses.POST,
        "https://test.c360a.salesforce.com/api/v3/query",
        callback=check_request,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
        query_settings={"time_zone": "UTC", "lc_time": "en_US"},
    )
    client.execute_query("SELECT 1", settings={"time_zone": "America/New_York"})


@responses.activate
def test_execute_query_settings_rejects_non_string_value():
    """Settings values must be strings, matching the server's Map<String,String>
    contract; a non-string value must be rejected before any request is sent."""
    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )

    with pytest.raises(ProgrammingError):
        client.execute_query("SELECT 1", settings={"query_row_limit": 100})


@pytest.mark.parametrize(
    "defaults, per_call, expected",
    [
        ({"time_zone": "UTC", "lc_time": "en_US"}, {"time_zone": None}, {"lc_time": "en_US"}),
        ({"time_zone": "UTC"}, {"lc_time": None}, {"time_zone": "UTC"}),
        ({"time_zone": "UTC"}, {"timezone": "Asia/Tokyo"}, {"time_zone": "UTC", "timezone": "Asia/Tokyo"}),
    ],
)
def test_merge_settings(defaults, per_call, expected):
    """A per-call None drops a key for one call; other names pass through unchanged."""
    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
        query_settings=defaults,
    )
    assert client._merge_settings(per_call) == expected


def test_merge_settings_rejects_none_in_connection_defaults():
    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
        query_settings={"time_zone": None},
    )
    with pytest.raises(ProgrammingError, match="must be a string"):
        client._merge_settings(None)


@pytest.mark.parametrize(
    "settings", ["time_zone=UTC", [("time_zone", "UTC")], {1: "UTC"}, {b"time_zone": "UTC"}, [], "", False, 0]
)
def test_merge_settings_rejects_non_mapping_or_non_string_names(settings):
    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )
    with pytest.raises(ProgrammingError):
        client._merge_settings(settings)


@responses.activate
def test_named_parameters_translated_to_qmark_v3():
    """The driver advertises paramstyle='named', but v3 accepts only positional
    (qmark) parameters. A :name placeholder in the SQL must be rewritten to ?
    and its value emitted positionally, or the server rejects the query with
    "conflicting parameter style 'named' ... set to 'qmark'"."""

    def check_request(request):
        body = json.loads(request.body.decode("utf-8"))
        assert body["sql"] == "SELECT ? AS msg"
        assert body["parameters"] == [{"type": "varchar", "value": "hi there"}]

        status_header = {
            "queryId": "q1",
            "completionStatus": "RESULTS_PRODUCED",
            "progress": 1.0,
            "rowCount": 0,
            "chunkCount": 0,
        }
        return (
            200,
            {"x-hyperdb-status": json.dumps(status_header)},
            _EMPTY_ARROW,
        )

    responses.add_callback(
        responses.POST,
        "https://test.c360a.salesforce.com/api/v3/query",
        callback=check_request,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )
    client.execute_query("SELECT :greeting AS msg", parameters={"greeting": "hi there"})


@responses.activate
def test_named_parameter_reuse_translated_positionally_v3():
    """A named parameter used more than once expands to one positional ? per
    occurrence, with the value repeated in the parameters array."""

    def check_request(request):
        body = json.loads(request.body.decode("utf-8"))
        assert body["sql"] == "SELECT ? AS a, ? + 1 AS b"
        assert body["parameters"] == [
            {"type": "bigint", "value": "7"},
            {"type": "bigint", "value": "7"},
        ]

        status_header = {
            "queryId": "q1",
            "completionStatus": "RESULTS_PRODUCED",
            "progress": 1.0,
            "rowCount": 0,
            "chunkCount": 0,
        }
        return (
            200,
            {"x-hyperdb-status": json.dumps(status_header)},
            _EMPTY_ARROW,
        )

    responses.add_callback(
        responses.POST,
        "https://test.c360a.salesforce.com/api/v3/query",
        callback=check_request,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )
    client.execute_query("SELECT :n AS a, :n + 1 AS b", parameters={"n": 7})


@responses.activate
def test_qmark_sql_passes_through_unchanged_v3():
    """SQL that already uses positional ? placeholders (e.g. internal catalog
    queries) has no :name tokens: the SQL is left untouched and the parameter
    array is built from the dict's insertion order."""

    def check_request(request):
        body = json.loads(request.body.decode("utf-8"))
        assert body["sql"] == "SELECT * FROM t WHERE a = ? AND b = ?"
        assert body["parameters"] == [
            {"type": "varchar", "value": "x"},
            {"type": "varchar", "value": "y"},
        ]

        status_header = {
            "queryId": "q1",
            "completionStatus": "RESULTS_PRODUCED",
            "progress": 1.0,
            "rowCount": 0,
            "chunkCount": 0,
        }
        return (
            200,
            {"x-hyperdb-status": json.dumps(status_header)},
            _EMPTY_ARROW,
        )

    responses.add_callback(
        responses.POST,
        "https://test.c360a.salesforce.com/api/v3/query",
        callback=check_request,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )
    # dict order (a then b) defines positional order for qmark SQL
    client.execute_query(
        "SELECT * FROM t WHERE a = ? AND b = ?",
        parameters={"a": "x", "b": "y"},
    )


@responses.activate
def test_named_translation_leaves_type_casts_alone_v3():
    """Postgres :: type casts must not be mistaken for :name placeholders when
    translating. Only the genuine :name (present in params) is rewritten."""

    def check_request(request):
        body = json.loads(request.body.decode("utf-8"))
        # ::regclass cast preserved; :kind rewritten to ?
        assert body["sql"] == "SELECT 'x'::regclass WHERE relkind = ?"
        assert body["parameters"] == [{"type": "varchar", "value": "r"}]

        status_header = {
            "queryId": "q1",
            "completionStatus": "RESULTS_PRODUCED",
            "progress": 1.0,
            "rowCount": 0,
            "chunkCount": 0,
        }
        return (
            200,
            {"x-hyperdb-status": json.dumps(status_header)},
            _EMPTY_ARROW,
        )

    responses.add_callback(
        responses.POST,
        "https://test.c360a.salesforce.com/api/v3/query",
        callback=check_request,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )
    client.execute_query(
        "SELECT 'x'::regclass WHERE relkind = :kind",
        parameters={"kind": "r"},
    )


@responses.activate
def test_get_query_status_v3():
    """Test getting query status (v3 API)."""
    # getQueryStatusV3 returns QueryStatus as the JSON body directly; it never
    # sets x-hyperdb-status (that header is only set by the POST /v3/query path).
    responses.add(
        responses.GET,
        "https://test.c360a.salesforce.com/api/v3/query/query123",
        json={
            "queryId": "query123",
            "completionStatus": "FINISHED",
            "progress": 1.0,
            "rowCount": 1000,
            "chunkCount": 1,
        },
        status=200,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )

    status = client.get_query_status("query123")

    assert status.query_id == "query123"
    assert status.is_complete()
    assert status.row_count == 1000


@responses.activate
def test_fetch_results_v3():
    """Test fetching query results (v3 API)."""

    def check_request(request):
        # Verify v3 query parameters
        assert "offset=0" in request.url
        assert "limit=1000000" in request.url
        assert "byteLimit=20971520" in request.url
        # v3 should not have rowLimit or omitSchema params
        assert "rowLimit" not in request.url
        assert "omitSchema" not in request.url
        # v3 should not have workload param in query string
        assert "workload=" not in request.url

        return (
            200,
            {},
            build_arrow_ipc_bytes(
                [pa.field("id", pa.decimal128(10, 0), nullable=False), pa.field("value", pa.string(), nullable=True)],
                [(1, "first"), (2, "second")],
            ),
        )

    responses.add_callback(
        responses.GET,
        "https://test.c360a.salesforce.com/api/v3/query/query123/rows",
        callback=check_request,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )

    response = client.fetch_results(query_id="query123", offset=0, row_limit=1000000, omit_schema=False)

    assert len(response.data) == 2
    assert response.data[0] == (1, "first")
    assert response.returned_rows == 2
    assert len(response.metadata) == 2


@responses.activate
def test_cancel_query_v3():
    """Test cancelling a running query (v3 API)."""
    responses.add(
        responses.DELETE,
        "https://test.c360a.salesforce.com/api/v3/query/query123",
        status=204,  # v3 returns 204 No Content on success
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )

    # Should not raise any exception
    client.cancel_query("query123")


@responses.activate
def test_error_response_v3():
    """Test v3 error response mapping."""
    responses.add(
        responses.POST,
        "https://test.c360a.salesforce.com/api/v3/query",
        json={
            "timestamp": "2026-07-22T10:55:07.000+00:00",
            "error": "COMMON_ERROR_GENERIC",
            "message": "SQL syntax error: unexpected token",
            "path": "/api/v3/query",
            "tenantId": "tenant123",
            "internalErrorCode": "COMMON_ERROR_GENERIC",
            "details": {},
        },
        status=400,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )

    with pytest.raises(ProgrammingError) as exc_info:
        client.execute_query("SELECT * FROM invalid syntax")

    # Without an x-hyperdb-status header the body is not read: generic error
    assert "HTTP 400" in str(exc_info.value)
    assert exc_info.value.sqlstate == "HY000"
    assert exc_info.value.http_status == 400


@responses.activate
def test_poll_until_complete_v3():
    """Test polling until query completes (v3 API)."""
    # getQueryStatusV3 returns QueryStatus as the JSON body directly; it never
    # sets x-hyperdb-status (that header is only set by the POST /v3/query path).
    # First poll: still running
    responses.add(
        responses.GET,
        "https://test.c360a.salesforce.com/api/v3/query/query123",
        json={
            "queryId": "query123",
            "completionStatus": "RUNNING_OR_UNSPECIFIED",
            "progress": 0.5,
            "rowCount": 0,
            "chunkCount": 0,
        },
        status=200,
    )

    # Second poll: completed
    responses.add(
        responses.GET,
        "https://test.c360a.salesforce.com/api/v3/query/query123",
        json={
            "queryId": "query123",
            "completionStatus": "FINISHED",
            "progress": 1.0,
            "rowCount": 100,
            "chunkCount": 1,
        },
        status=200,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )

    status = client.poll_until_complete("query123", poll_interval_ms=100, timeout_seconds=10)

    assert status.is_complete()
    assert status.row_count == 100


@responses.activate
def test_get_query_status_with_long_polling():
    """Test query status with long-polling."""

    def check_request(request):
        assert "waitTimeMs" in request.url
        # getQueryStatusV3 returns QueryStatus as the JSON body directly; it
        # never sets x-hyperdb-status (that header is only set by POST /v3/query).
        status_body = {
            "queryId": "q1",
            "completionStatus": "RUNNING_OR_UNSPECIFIED",
            "progress": 0.8,
            "rowCount": 0,
            "chunkCount": 0,
        }
        return (200, {}, json.dumps(status_body))

    responses.add_callback(
        responses.GET,
        "https://test.c360a.salesforce.com/api/v3/query/q1",
        callback=check_request,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )

    status = client.get_query_status("q1", wait_time_ms=5000)
    assert status.is_running()


@responses.activate
def test_fetch_results_empty_body_returns_an_empty_response():
    """Under ADAPTIVE transfer mode a chunk with no Arrow part yet comes back 200 with a zero-length body."""
    responses.add(responses.GET, "https://test.c360a.salesforce.com/api/v3/query/query123/rows", body=b"", status=200)

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )
    response = client.fetch_results("query123", offset=0)

    assert response.data == []
    assert response.metadata == []
    assert response.returned_rows == 0


@responses.activate
def test_fetch_results_with_offset():
    """Test fetching results with pagination offset."""

    def check_request(request):
        assert "offset=100" in request.url
        assert "limit=50" in request.url
        assert "byteLimit=20971520" in request.url
        assert "rowLimit" not in request.url
        assert "omitSchema" not in request.url
        return (200, {}, build_arrow_ipc_bytes([pa.field("v", pa.string(), nullable=True)], [("row101",)]))

    responses.add_callback(
        responses.GET,
        "https://test.c360a.salesforce.com/api/v3/query/query123/rows",
        callback=check_request,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )

    response = client.fetch_results("query123", offset=100, row_limit=50)
    assert response.returned_rows == 1


@responses.activate
def test_retry_on_500():
    """Idempotent calls (here a status poll) are retried automatically on 500 errors."""
    status_url = "https://test.c360a.salesforce.com/api/v3/query/q1"
    for _ in range(2):
        responses.add(responses.GET, status_url, json={"error": "Internal Server Error"}, status=500)
    responses.add(responses.GET, status_url, json={"queryId": "q1", "completionStatus": "RESULTS_PRODUCED"}, status=200)

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )

    # Should succeed after retries
    with patch("salesforce_datacloud_connector.api.client.time.sleep"):
        status = client.get_query_status("q1")
    assert status.query_id == "q1"
    assert len(responses.calls) == 3


@responses.activate
def test_no_retry_on_400():
    """Test that 400 errors are not retried."""
    responses.add(
        responses.POST,
        "https://test.c360a.salesforce.com/api/v3/query",
        json={"message": "SQL syntax error"},
        status=400,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )

    with pytest.raises(ProgrammingError):
        client.execute_query("SELECT * FROM invalid syntax")

    # Should only make one call (no retries)
    assert len(responses.calls) == 1


@responses.activate
def test_workload_parameter():
    """Test that workload parameter is included in requests."""

    def check_request(request):
        assert request.headers.get("x-hyperdb-workload") == "python-connector-v2_my_app"
        assert "workload=" not in request.url
        status_header = {
            "queryId": "q1",
            "completionStatus": "RESULTS_PRODUCED",
            "progress": 1.0,
            "rowCount": 0,
            "chunkCount": 0,
        }
        return (
            200,
            {"x-hyperdb-status": json.dumps(status_header)},
            _EMPTY_ARROW,
        )

    responses.add_callback(
        responses.POST,
        "https://test.c360a.salesforce.com/api/v3/query",
        callback=check_request,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
        workload="my_app",
    )

    client.execute_query("SELECT 1")


@responses.activate
def test_dataspace_header():
    """Test that dataspace is included as a request header."""

    def check_request(request):
        assert request.headers.get("ctx-dataspace-ds_name") == "custom_space"
        assert "dataspace" not in request.url
        status_header = {
            "queryId": "q1",
            "completionStatus": "RESULTS_PRODUCED",
            "progress": 1.0,
            "rowCount": 0,
            "chunkCount": 0,
        }
        return (
            200,
            {"x-hyperdb-status": json.dumps(status_header)},
            _EMPTY_ARROW,
        )

    responses.add_callback(
        responses.POST,
        "https://test.c360a.salesforce.com/api/v3/query",
        callback=check_request,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
        dataspace="custom_space",
    )

    client.execute_query("SELECT 1")


@responses.activate
def test_default_user_agent_header():
    """Every off-core call carries a User-Agent identifying the driver, matching
    the JDBC driver's 'salesforce-datacloud-jdbc/{version}' convention. The
    product token is the literal 'salesforce-cdp-connector' and the version is
    the package __version__."""
    from salesforce_datacloud_connector import __version__

    def check_request(request):
        assert request.headers.get("User-Agent") == f"salesforce-cdp-connector/{__version__}"
        status_header = {
            "queryId": "q1",
            "completionStatus": "RESULTS_PRODUCED",
            "progress": 1.0,
            "rowCount": 0,
            "chunkCount": 0,
        }
        return (
            200,
            {"x-hyperdb-status": json.dumps(status_header)},
            _EMPTY_ARROW,
        )

    responses.add_callback(
        responses.POST,
        "https://test.c360a.salesforce.com/api/v3/query",
        callback=check_request,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )
    client.execute_query("SELECT 1")


@responses.activate
def test_user_agent_append():
    """A caller-supplied user_agent is appended after the driver's own token
    (space-separated), so the driver token always leads."""
    from salesforce_datacloud_connector import __version__

    def check_request(request):
        assert request.headers.get("User-Agent") == (f"salesforce-cdp-connector/{__version__} my-app/1.0")
        status_header = {
            "queryId": "q1",
            "completionStatus": "RESULTS_PRODUCED",
            "progress": 1.0,
            "rowCount": 0,
            "chunkCount": 0,
        }
        return (
            200,
            {"x-hyperdb-status": json.dumps(status_header)},
            _EMPTY_ARROW,
        )

    responses.add_callback(
        responses.POST,
        "https://test.c360a.salesforce.com/api/v3/query",
        callback=check_request,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
        user_agent="my-app/1.0",
    )
    client.execute_query("SELECT 1")


@responses.activate
def test_blank_user_agent_falls_back_to_default():
    """A blank/whitespace user_agent must not produce a trailing space; it
    behaves as if no user_agent was supplied."""
    from salesforce_datacloud_connector import __version__

    def check_request(request):
        assert request.headers.get("User-Agent") == f"salesforce-cdp-connector/{__version__}"
        status_header = {
            "queryId": "q1",
            "completionStatus": "RESULTS_PRODUCED",
            "progress": 1.0,
            "rowCount": 0,
            "chunkCount": 0,
        }
        return (
            200,
            {"x-hyperdb-status": json.dumps(status_header)},
            _EMPTY_ARROW,
        )

    responses.add_callback(
        responses.POST,
        "https://test.c360a.salesforce.com/api/v3/query",
        callback=check_request,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
        user_agent="   ",
    )
    client.execute_query("SELECT 1")


@responses.activate
def test_auth_token_included():
    """Test that auth token is included in request headers."""

    def check_request(request):
        assert "Authorization" in request.headers
        assert request.headers["Authorization"] == "Bearer mock_token_12345"
        status_header = {
            "queryId": "q1",
            "completionStatus": "RESULTS_PRODUCED",
            "progress": 1.0,
            "rowCount": 0,
            "chunkCount": 0,
        }
        return (
            200,
            {"x-hyperdb-status": json.dumps(status_header)},
            _EMPTY_ARROW,
        )

    responses.add_callback(
        responses.POST,
        "https://test.c360a.salesforce.com/api/v3/query",
        callback=check_request,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )

    client.execute_query("SELECT 1")


@responses.activate
def test_execute_query_missing_status_header_raises_operational_error():
    """A 200 response with no x-hyperdb-status header must raise a clear
    OperationalError, not a downstream AttributeError (status lives only in
    the header in v3)."""
    responses.add(
        responses.POST,
        "https://test.c360a.salesforce.com/api/v3/query",
        body=build_arrow_ipc_bytes([pa.field("name", pa.string(), nullable=True)], [("Alice",)]),
        # NOTE: deliberately no x-hyperdb-status header
        status=200,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )

    with pytest.raises(OperationalError, match="x-hyperdb-status"):
        client.execute_query("SELECT name FROM users")


def test_query_status_from_dict_real_payload():
    """Verbatim shape v3 emits in the x-hyperdb-status response header."""
    status = QueryStatus.from_dict(
        {
            "queryId": "q1",
            "completionStatus": "Finished",
            "progress": 1.0,
            "rowCount": 1288,
            "chunkCount": 1,
            "expirationTime": "2025-09-26T10:55:07.438Z",
        }
    )

    assert status.query_id == "q1"
    assert status.is_complete()
    assert status.row_count == 1288
    assert status.chunk_count == 1
    assert status.progress == 1.0
    assert status.expiration_time == "2025-09-26T10:55:07.438Z"


def test_query_status_from_empty_dict_does_not_throw():
    status = QueryStatus.from_dict({})
    assert status.query_id == ""
    assert status.completion_status == ""
    assert status.progress == 0.0
    assert status.row_count == 0
    assert status.chunk_count == 0
    assert status.expiration_time is None


# --- Arrow output format (v3 Accept: application/vnd.apache.arrow.stream) ---


def test_client_rejects_output_format_keyword():
    """output_format was removed; the client always negotiates Arrow."""
    with pytest.raises(TypeError, match="output_format"):
        DataCloudQueryClient(
            tenant_endpoint="https://test.c360a.salesforce.com",
            auth_token_getter=mock_token_getter,
            output_format="arrow",
        )


@responses.activate
def test_execute_query_arrow_default_sends_arrow_accept_and_parses_body():
    """POST /query with the default (arrow) client sends the Arrow Accept
    header and parses the IPC-stream response body into native Python types."""
    fields = [
        pa.field("name", pa.string(), nullable=True),
        pa.field("age", pa.decimal128(10, 0), nullable=False),
    ]
    arrow_body = build_arrow_ipc_bytes(fields, [("Alice", 30), ("Bob", 25)])

    def check_request(request):
        assert request.headers.get("Accept") == "application/vnd.apache.arrow.stream"
        status_header = {
            "queryId": "q1",
            "completionStatus": "RESULTS_PRODUCED",
            "progress": 1.0,
            "rowCount": 2,
            "chunkCount": 1,
        }
        return (200, {"x-hyperdb-status": json.dumps(status_header)}, arrow_body)

    responses.add_callback(
        responses.POST,
        "https://test.c360a.salesforce.com/api/v3/query",
        callback=check_request,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )

    response = client.execute_query("SELECT name, age FROM users")

    assert response.data == [("Alice", Decimal("30")), ("Bob", Decimal("25"))]
    assert response.metadata[0].type == "varchar"
    assert response.metadata[1].type == "numeric"
    assert response.returned_rows == 2


@responses.activate
def test_execute_query_arrow_empty_body_means_still_running_not_a_parse_error():
    """Under ADAPTIVE transfer mode, a query with no rows yet gets a 200 with
    x-hyperdb-status set but a zero-length Arrow body (QS writes `new byte[0]`
    when there's no Hyper binary part yet) -- this must surface as a zero-row,
    still-running response, not an Arrow parse failure."""

    def check_request(request):
        status_header = {
            "queryId": "q1",
            "completionStatus": "RUNNING",
            "progress": 0.0,
            "rowCount": 0,
            "chunkCount": 0,
        }
        return (200, {"x-hyperdb-status": json.dumps(status_header)}, b"")

    responses.add_callback(
        responses.POST,
        "https://test.c360a.salesforce.com/api/v3/query",
        callback=check_request,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )

    response = client.execute_query("SELECT name, age FROM users")

    assert response.data == []
    assert response.metadata == []
    assert response.status.completion_status == "RUNNING"
    assert response.status.query_id == "q1"


@responses.activate
def test_fetch_results_arrow_default_sends_arrow_accept_and_parses_body():
    """GET /rows with the default (arrow) client sends the Arrow Accept
    header and parses the IPC-stream response body."""
    fields = [pa.field("value", pa.string(), nullable=True)]
    arrow_body = build_arrow_ipc_bytes(fields, [("first",), ("second",)])

    def check_request(request):
        assert request.headers.get("Accept") == "application/vnd.apache.arrow.stream"
        return (200, {}, arrow_body)

    responses.add_callback(
        responses.GET,
        "https://test.c360a.salesforce.com/api/v3/query/query123/rows",
        callback=check_request,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )

    response = client.fetch_results(query_id="query123")

    assert response.data == [("first",), ("second",)]
    assert response.returned_rows == 2


@responses.activate
def test_get_query_status_sends_json_accept_even_when_client_is_arrow():
    """The status endpoint has no Arrow variant per the v3 spec: even a
    client configured for Arrow output must request JSON for status."""

    def check_request(request):
        assert request.headers.get("Accept") == "application/json"
        # getQueryStatusV3 returns QueryStatus as the JSON body directly and
        # never sets x-hyperdb-status (that header is only set by the POST
        # /v3/query path) -- no header here is intentional, not an oversight.
        status_body = {
            "queryId": "q1",
            "completionStatus": "FINISHED",
            "progress": 1.0,
            "rowCount": 5,
            "chunkCount": 1,
        }
        return (200, {}, json.dumps(status_body))

    responses.add_callback(
        responses.GET,
        "https://test.c360a.salesforce.com/api/v3/query/q1",
        callback=check_request,
    )

    # The client always requests Arrow for row data; get_query_status must still
    # negotiate JSON since the status body is never Arrow.
    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )

    status = client.get_query_status("q1")
    assert status.row_count == 5


@responses.activate
def test_cancel_query_sends_json_accept_even_when_client_is_arrow():
    """cancel_query has no response body to parse either way, but must still
    default to the JSON Accept header rather than inheriting the client's
    Arrow data format."""

    def check_request(request):
        assert request.headers.get("Accept") == "application/json"
        return (204, {}, "")

    responses.add_callback(
        responses.DELETE,
        "https://test.c360a.salesforce.com/api/v3/query/query123",
        callback=check_request,
    )

    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )
    client.cancel_query("query123")


def test_query_status_unknown_keys_ignored():
    """Forward-compat: extra fields the server may add later must not raise."""
    status = QueryStatus.from_dict(
        {
            "queryId": "q1",
            "completionStatus": "Finished",
            "progress": 1.0,
            "rowCount": 0,
            "chunkCount": 0,
            "newServerSideField": {"foo": "bar"},
        }
    )
    assert status.is_complete()


_QUERY_URL = "https://test.c360a.salesforce.com/api/v3/query"


@pytest.mark.parametrize(
    "failure",
    [
        requests.exceptions.ReadTimeout("Read timed out. (read timeout=30)"),
        requests.exceptions.ConnectionError("connection reset"),
        {"status": 503},
        {"status": 429},
    ],
    ids=["read-timeout", "connection-error", "503", "429"],
)
def test_query_post_is_never_retried(failure):
    """Each query POST creates a new query on the server, so a failed or timed-out POST must surface
    the error instead of resubmitting the SQL."""
    with responses.RequestsMock() as rsps, patch("salesforce_datacloud_connector.api.client.time.sleep") as sleep:
        if isinstance(failure, Exception):
            rsps.add(responses.POST, _QUERY_URL, body=failure)
        else:
            rsps.add(responses.POST, _QUERY_URL, json={"message": "busy"}, **failure)

        with pytest.raises(DatabaseError):
            _client().execute_query("SELECT 1")

        assert len(rsps.calls) == 1
        sleep.assert_not_called()


def test_idempotent_get_is_still_retried_after_a_network_error():
    status_url = f"{_QUERY_URL}/q1"
    with responses.RequestsMock() as rsps, patch("salesforce_datacloud_connector.api.client.time.sleep"):
        rsps.add(responses.GET, status_url, body=requests.exceptions.ConnectionError("reset"))
        rsps.add(responses.GET, status_url, json={"queryId": "q1", "completionStatus": "RESULTS_PRODUCED"})

        status = _client().get_query_status("q1")

        assert status.query_id == "q1"
        assert len(rsps.calls) == 2


def _sleep_after_429(headers):
    status_url = f"{_QUERY_URL}/q1"
    with responses.RequestsMock() as rsps, patch("salesforce_datacloud_connector.api.client.time.sleep") as sleep:
        rsps.add(responses.GET, status_url, status=429, headers=headers, body="")
        rsps.add(responses.GET, status_url, json={"queryId": "q1", "completionStatus": "RESULTS_PRODUCED"})

        _client().get_query_status("q1")

        sleep.assert_called_once()
        return sleep.call_args.args[0]


def test_retried_response_waits_for_retry_after():
    assert _sleep_after_429({"Retry-After": "2"}) == 2


def test_retry_after_is_capped():
    assert _sleep_after_429({"Retry-After": "3600"}) == DataCloudQueryClient.MAX_RETRY_AFTER_SECONDS


@pytest.mark.parametrize("headers", [{}, {"Retry-After": "abc"}], ids=["missing", "invalid"])
def test_missing_or_invalid_retry_after_uses_default_wait(headers):
    assert _sleep_after_429(headers) == DataCloudQueryClient.RETRY_WAIT_SECONDS


def test_query_post_still_retried_once_after_an_expired_token():
    """A 401 is rejected before the query runs, so the single refresh-and-resend stays safe."""
    refreshed = []
    client = DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
        on_unauthorized=lambda: refreshed.append(True),
    )
    status_header = {"queryId": "q1", "completionStatus": "RESULTS_PRODUCED", "rowCount": 0, "chunkCount": 1}
    with responses.RequestsMock() as rsps:
        rsps.add(responses.POST, _QUERY_URL, json={"message": "expired"}, status=401)
        rsps.add(
            responses.POST,
            _QUERY_URL,
            body=_EMPTY_ARROW,
            headers={"x-hyperdb-status": json.dumps(status_header)},
        )

        client.execute_query("SELECT 1")

        assert len(rsps.calls) == 2
    assert refreshed == [True]


def _capture_query_body(client, **kwargs):
    """Run execute_query against a mocked POST and return the JSON body that was sent."""
    sent = {}

    def check_request(request):
        sent.update(json.loads(request.body.decode("utf-8")))
        status_header = {"queryId": "q1", "completionStatus": "RESULTS_PRODUCED", "rowCount": 0, "chunkCount": 1}
        return (
            200,
            {"x-hyperdb-status": json.dumps(status_header)},
            _EMPTY_ARROW,
        )

    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.POST, "https://test.c360a.salesforce.com/api/v3/query", callback=check_request)
        client.execute_query("SELECT 1", **kwargs)
    return sent


def _error_status_header(sqlstate, message, **extra):
    """Build an x-hyperdb-status value as the server sends it with an error (ensure_ascii keeps it header-safe)."""
    error = {
        "error": sqlstate,
        "message": message,
        "details": {"customerDetail": "line 1, column 15", "errorSource": "User", "position": {"startPosition": 15}},
    }
    return json.dumps(
        {"queryId": None, "completionStatus": "ERROR", "chunkCount": 0, "rowCount": 0, "error": error, **extra}
    )


def _execute_expecting_error(status, headers=None, **response_kwargs):
    with responses.RequestsMock() as rsps, patch("salesforce_datacloud_connector.api.client.time.sleep"):
        rsps.add(responses.POST, _QUERY_URL, status=status, headers=headers or {}, **response_kwargs)
        with pytest.raises(Error) as excinfo:
            _client().execute_query("SELECT * FROM no_such_table_xyz")
    return excinfo.value


@pytest.mark.parametrize(
    "sqlstate, expected_class",
    [
        ("42P01", ProgrammingError),  # undefined table
        ("42883", ProgrammingError),  # undefined function
        ("22P02", DataError),  # invalid text representation (bad cast)
        ("22012", DataError),  # division by zero
        ("23505", IntegrityError),
        ("0A000", NotSupportedError),
        ("57014", OperationalError),  # query canceled
        ("53200", OperationalError),  # out of memory
        ("XX000", InternalError),
    ],
)
def test_error_header_sqlstate_selects_exception_class(sqlstate, expected_class):
    err = _execute_expecting_error(
        400, headers={"x-hyperdb-status": _error_status_header(sqlstate, "server said no")}, body=""
    )

    assert type(err) is expected_class
    assert err.sqlstate == sqlstate
    assert err.http_status == 400
    assert "server said no" in str(err)
    assert f"SQLSTATE: {sqlstate}" in str(err)
    assert err.details["customerDetail"] == "line 1, column 15"
    assert err.details["errorSource"] == "User"
    assert err.details["position"] == {"startPosition": 15}


def test_error_header_message_wins_over_empty_body():
    """The unknown-table response has an empty body: the message lives only in the header."""
    message = 'table "no_such_table_xyz" does not exist [TraceId: abc]'
    err = _execute_expecting_error(400, headers={"x-hyperdb-status": _error_status_header("42P01", message)}, body="")

    assert isinstance(err, ProgrammingError)
    assert message in str(err)
    assert "API request failed" not in str(err)


def test_error_header_non_ascii_message_round_trips():
    message = "Spalte „für“ existiert nicht – ☃"
    header = _error_status_header("42703", message)
    assert header.isascii()  # json.dumps escapes non-ASCII, as the server does

    err = _execute_expecting_error(400, headers={"x-hyperdb-status": header}, body="")

    assert message in str(err)


def test_error_header_applies_to_follow_up_calls():
    status_url = f"{_QUERY_URL}/q1/rows"
    header = _error_status_header("57014", "canceling statement due to user request", queryId="q1")
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, status_url, status=400, headers={"x-hyperdb-status": header}, body="")
        with pytest.raises(OperationalError) as excinfo:
            _client().fetch_results("q1", offset=0)

    assert excinfo.value.sqlstate == "57014"
    assert "canceling statement" in str(excinfo.value)


def test_unmapped_http_status_falls_back_to_database_error():
    err = _execute_expecting_error(418, headers={}, body="")

    assert type(err) is DatabaseError


def test_error_message_follows_the_jdbc_layout():
    header = _error_status_header("42P01", 'table "t" does not exist [TraceId: abc]', queryId="q1")
    err = _execute_expecting_error(400, headers={"x-hyperdb-status": header}, body="")

    assert str(err) == (
        'Failed to execute query: table "t" does not exist [TraceId: abc]\nSQLSTATE: 42P01\nQUERY-ID: q1'
    )


def test_error_message_has_no_query_id_line_when_the_server_sent_none():
    err = _execute_expecting_error(400, headers={"x-hyperdb-status": _error_status_header("42601", "syntax")}, body="")

    assert str(err) == "Failed to execute query: syntax\nSQLSTATE: 42601"


def test_error_without_header_is_generic_and_ignores_the_body():
    err = _execute_expecting_error(400, json={"message": "SQL syntax error"})

    assert type(err) is ProgrammingError  # the HTTP status still picks the class
    assert str(err) == "Failed to execute query: HTTP 400 Bad Request\nSQLSTATE: HY000"
    assert err.sqlstate == "HY000"
    assert err.details is None
    assert err.http_status == 400


@pytest.mark.parametrize("header", ["not json", "[]", '{"completionStatus": "ERROR"}', '{"error": "oops"}'])
def test_error_with_unusable_header_is_generic(header):
    err = _execute_expecting_error(400, headers={"x-hyperdb-status": header}, json={"message": "SQL syntax error"})

    assert type(err) is ProgrammingError
    assert str(err) == "Failed to execute query: HTTP 400 Bad Request\nSQLSTATE: HY000"
    assert err.sqlstate == "HY000"


@pytest.mark.parametrize(
    "status, expected_class", [(401, OperationalError), (404, ProgrammingError), (503, InternalError)]
)
def test_error_without_header_still_maps_the_http_status(status, expected_class):
    err = _execute_expecting_error(status, body="")

    assert type(err) is expected_class
    assert err.sqlstate == "HY000"


@pytest.mark.parametrize("sqlstate", [42, 4.2, ["42P01"], {"code": "42P01"}, "", None, True])
def test_error_header_with_non_string_sqlstate_is_generic(sqlstate):
    """A malformed SQLSTATE must not crash the mapping with a TypeError."""
    header = json.dumps({"error": {"error": sqlstate, "message": "boom"}})
    err = _execute_expecting_error(400, headers={"x-hyperdb-status": header}, body="")

    assert type(err) is ProgrammingError  # the HTTP status picks the class
    assert err.sqlstate == "HY000"
    assert str(err) == "Failed to execute query: boom\nSQLSTATE: HY000"


@pytest.mark.parametrize("message", [42, ["x"], {"a": 1}, "", None])
def test_error_header_with_non_string_message_uses_the_http_status_line(message):
    header = json.dumps({"error": {"error": "42601", "message": message}})
    err = _execute_expecting_error(400, headers={"x-hyperdb-status": header}, body="")

    assert str(err) == "Failed to execute query: HTTP 400 Bad Request\nSQLSTATE: 42601"


@pytest.mark.parametrize("details", ["text", ["x"], 7, {}])
def test_error_header_with_non_dict_details_has_no_details(details):
    header = json.dumps({"error": {"error": "42601", "message": "boom", "details": details}})
    err = _execute_expecting_error(400, headers={"x-hyperdb-status": header}, body="")

    assert err.details is None


def test_failed_row_fetch_does_not_say_failed_to_execute_query():
    header = _error_status_header("57014", "canceling statement", queryId="q1")
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, f"{_QUERY_URL}/q1/rows", status=400, headers={"x-hyperdb-status": header}, body="")
        with pytest.raises(OperationalError) as excinfo:
            _client().fetch_results("q1", offset=0)

    assert str(excinfo.value) == "Query request failed: canceling statement\nSQLSTATE: 57014\nQUERY-ID: q1"


def test_failed_cancel_does_not_say_failed_to_execute_query():
    header = _error_status_header("42P01", "no such query")
    with responses.RequestsMock() as rsps:
        rsps.add(responses.DELETE, f"{_QUERY_URL}/q1", status=404, headers={"x-hyperdb-status": header}, body="")
        with pytest.raises(ProgrammingError) as excinfo:
            _client().cancel_query("q1")

    assert str(excinfo.value).startswith("Query request failed: no such query")


def test_error_header_with_unknown_sqlstate_class_uses_http_status():
    err = _execute_expecting_error(500, headers={"x-hyperdb-status": _error_status_header("ZZ999", "odd")}, body="")

    assert type(err) is InternalError
    assert err.sqlstate == "ZZ999"
    assert "odd" in str(err)


_QUERY_URL = "https://test.c360a.salesforce.com/api/v3/query"


def _client():
    return DataCloudQueryClient(
        tenant_endpoint="https://test.c360a.salesforce.com",
        auth_token_getter=mock_token_getter,
    )


def test_execute_query_never_sends_row_limit():
    """The request must not carry queryRowLimit, otherwise the server silently truncates large
    results at that number of rows."""
    assert "queryRowLimit" not in _capture_query_body(_client())


# --- Malformed 200 responses must surface as DB-API errors ---------------------------------------

_ROWS_URL = "https://test.c360a.salesforce.com/api/v3/query/query123/rows"
_QUERY123_STATUS_URL = "https://test.c360a.salesforce.com/api/v3/query/query123"
_OK_STATUS_HEADER = json.dumps({"queryId": "q1", "completionStatus": "RESULTS_PRODUCED", "rowCount": 1})
_GOOD_ARROW = build_arrow_ipc_bytes([pa.field("n", pa.int64(), nullable=True)], [(i,) for i in range(500)])
_HTML_BODY = b"<html><head><title>502</title></head><body><h1>Bad Gateway</h1></body></html>"

_BAD_ARROW_BODIES = [
    pytest.param(_HTML_BODY, id="html"),
    pytest.param(b'{"error": "nope"}', id="json"),
    pytest.param(_GOOD_ARROW[:20], id="truncated-header"),
    pytest.param(_GOOD_ARROW[: len(_GOOD_ARROW) // 2], id="truncated-body"),
]


def _assert_malformed(exc_info, response_status=200):
    err = exc_info.value
    assert isinstance(err, OperationalError)
    assert err.http_status == response_status
    assert f"HTTP {response_status}" in str(err)
    assert "mock_token_12345" not in str(err)


@pytest.mark.parametrize("body", _BAD_ARROW_BODIES)
@responses.activate
def test_execute_query_malformed_arrow_body_raises_operational_error(body):
    responses.add(responses.POST, _QUERY_URL, body=body, headers={"x-hyperdb-status": _OK_STATUS_HEADER}, status=200)

    with pytest.raises(Error) as exc_info:
        _client().execute_query("SELECT 1")

    _assert_malformed(exc_info)
    assert exc_info.value.__cause__ is not None


@pytest.mark.parametrize("body", _BAD_ARROW_BODIES)
@responses.activate
def test_fetch_results_malformed_arrow_body_raises_operational_error(body):
    responses.add(responses.GET, _ROWS_URL, body=body, status=200)

    with pytest.raises(Error) as exc_info:
        _client().fetch_results("query123", offset=0)

    _assert_malformed(exc_info)


@responses.activate
def test_fetch_results_malformed_200_body_mentioning_out_of_range_is_not_an_empty_result():
    responses.add(responses.GET, _ROWS_URL, body="<p>Request out of range</p>", status=200)

    with pytest.raises(OperationalError):
        _client().fetch_results("query123", offset=0)


@responses.activate
def test_fetch_results_400_request_out_of_range_returns_an_empty_response():
    responses.add(
        responses.GET,
        _ROWS_URL,
        body="",
        headers={"x-hyperdb-status": _error_status_header("HY000", "Request out of range")},
        status=400,
    )

    response = _client().fetch_results("query123", offset=10**9)

    assert response.data == []
    assert response.returned_rows == 0


def _arrow_with_a_date_python_cannot_hold():
    """One date32 value past year 9999, which decodes to DataError("... out of range")."""
    import io

    schema = pa.schema([pa.field("d", pa.date32())])
    sink = io.BytesIO()
    with pa.ipc.new_stream(sink, schema) as writer:
        writer.write_batch(pa.record_batch([pa.array([3_000_000], pa.int32()).view(pa.date32())], schema=schema))
    return sink.getvalue()


@responses.activate
def test_fetch_results_value_out_of_range_for_python_raises_data_error():
    """A page whose value can't be decoded is an error, not the end of the results."""
    responses.add(responses.GET, _ROWS_URL, body=_arrow_with_a_date_python_cannot_hold(), status=200)

    with pytest.raises(DataError, match="out of range"):
        _client().fetch_results("query123", offset=0)


@responses.activate
def test_fetch_result_chunk_counts_rows_before_decoding_them():
    responses.add(responses.GET, _ROWS_URL, body=_arrow_with_a_date_python_cannot_hold(), status=200)

    chunk = _client().fetch_result_chunk("query123", offset=0)

    assert chunk.row_count == 1
    with pytest.raises(DataError, match="out of range"):
        chunk.decode()


def _arrow_response(body):
    response = requests.Response()
    response.status_code = 200
    response._content = body
    return response


def test_result_chunk_does_not_keep_the_http_response_alive():
    """A chunk waiting to be decoded holds the decoded stream, not the raw body as well."""
    import gc
    import weakref

    response = _arrow_response(_GOOD_ARROW)
    alive = weakref.ref(response)
    chunk = DataCloudQueryClient._chunk_from_response(response)
    del response
    gc.collect()

    assert alive() is None
    assert chunk.decode().returned_rows == chunk.row_count


def test_result_chunk_decode_failure_is_reported_by_body_size():
    chunk = DataCloudQueryClient._chunk_from_response(_arrow_response(_GOOD_ARROW))

    with patch(
        "salesforce_datacloud_connector.api.client.QueryResponse.from_arrow_array", side_effect=ValueError("bad")
    ):
        with pytest.raises(OperationalError) as exc_info:
            chunk.decode()

    assert str(exc_info.value) == (
        f"Query response is not a valid Arrow stream (HTTP 200): <binary body, {len(_GOOD_ARROW)} bytes>"
    )


@responses.activate
def test_malformed_html_body_is_reported_as_stripped_text():
    responses.add(responses.GET, _ROWS_URL, body=_HTML_BODY, status=200)

    with pytest.raises(OperationalError) as exc_info:
        _client().fetch_results("query123", offset=0)

    message = str(exc_info.value)
    assert "Bad Gateway" in message
    assert "<html>" not in message and "<h1>" not in message


@responses.activate
def test_malformed_binary_body_is_reported_by_size_only():
    body = _GOOD_ARROW[: len(_GOOD_ARROW) // 2]
    responses.add(responses.GET, _ROWS_URL, body=body, status=200)

    with pytest.raises(OperationalError) as exc_info:
        _client().fetch_results("query123", offset=0)

    assert f"<binary body, {len(body)} bytes>" in str(exc_info.value)


@responses.activate
def test_malformed_body_excerpt_is_truncated():
    responses.add(responses.GET, _ROWS_URL, body=b"<p>" + b"x" * 5000 + b"</p>", status=200)

    with pytest.raises(OperationalError) as exc_info:
        _client().fetch_results("query123", offset=0)

    assert 0 < str(exc_info.value).count("x") <= 200


@pytest.mark.parametrize("header", ["not json", "{truncated", "[]", "null", '"text"'])
@responses.activate
def test_execute_query_malformed_status_header_raises_operational_error(header):
    responses.add(responses.POST, _QUERY_URL, body=_EMPTY_ARROW, headers={"x-hyperdb-status": header}, status=200)

    with pytest.raises(Error) as exc_info:
        _client().execute_query("SELECT 1")

    assert isinstance(exc_info.value, OperationalError)
    assert "status" in str(exc_info.value)


@pytest.mark.parametrize(
    "body",
    [
        pytest.param(_HTML_BODY, id="html"),
        pytest.param(b"", id="empty"),
        pytest.param(b'{"queryId": "q1", "rowC', id="truncated-json"),
        pytest.param(b"[1, 2]", id="json-array"),
        pytest.param(b'{"completionStatus": null}', id="null-field"),
    ],
)
@responses.activate
def test_get_query_status_malformed_body_raises_operational_error(body):
    responses.add(responses.GET, _QUERY123_STATUS_URL, body=body, status=200)

    with pytest.raises(Error) as exc_info:
        _client().get_query_status("query123")

    _assert_malformed(exc_info)


@responses.activate
def test_poll_until_complete_malformed_status_body_raises_operational_error():
    responses.add(responses.GET, _QUERY123_STATUS_URL, body=_HTML_BODY, status=200)

    with pytest.raises(OperationalError):
        _client().poll_until_complete("query123")


# --- The server trace id on errors -------------------------------------


_STATUS_URL = f"{_QUERY_URL}/q1"
_STATUS_OK = {"queryId": "q1", "completionStatus": "RESULTS_PRODUCED"}


@pytest.mark.parametrize("header", ["X-B3-TraceId", "x-b3-traceid", "x-trace-id", "X-Trace-Id"])
def test_error_carries_the_trace_id_from_either_header(header):
    err = _execute_expecting_error(503, headers={header: "463ac35c9f6413ad"}, body="")

    assert err.trace_id == "463ac35c9f6413ad"
    assert (
        str(err) == "Failed to execute query: HTTP 503 Service Unavailable\nSQLSTATE: HY000\nTRACE-ID: 463ac35c9f6413ad"
    )


def test_b3_trace_id_wins_over_x_trace_id():
    err = _execute_expecting_error(503, headers={"X-B3-TraceId": "b3id", "x-trace-id": "other"}, body="")

    assert err.trace_id == "b3id"


def test_trace_id_is_added_to_a_server_described_error():
    header = _error_status_header("42P01", "table does not exist", queryId="q1")
    err = _execute_expecting_error(400, headers={"x-hyperdb-status": header, "X-B3-TraceId": "abc123"}, body="")

    assert type(err) is ProgrammingError
    assert err.sqlstate == "42P01"
    assert err.trace_id == "abc123"
    assert str(err) == "Failed to execute query: table does not exist\nSQLSTATE: 42P01\nQUERY-ID: q1\nTRACE-ID: abc123"


def test_trace_id_does_not_pollute_the_query_id_line():
    header = _error_status_header("42P01", "table does not exist", queryId="q1")
    err = _execute_expecting_error(400, headers={"x-hyperdb-status": header, "X-B3-TraceId": "abc123"}, body="")

    lines = str(err).split("\n")
    assert "QUERY-ID: q1" in lines
    assert lines[-1] == "TRACE-ID: abc123"


def test_trace_id_is_not_repeated_when_the_server_text_already_has_it():
    header = _error_status_header("42P01", "table does not exist [TraceId:abc123]", queryId="q1")
    err = _execute_expecting_error(400, headers={"x-hyperdb-status": header, "X-B3-TraceId": "abc123"}, body="")

    assert err.trace_id == "abc123"
    assert str(err).count("abc123") == 1
    assert "TRACE-ID:" not in str(err)


def test_trace_id_is_reported_after_retries_are_exhausted():
    with responses.RequestsMock() as rsps, patch("salesforce_datacloud_connector.api.client.time.sleep"):
        for _ in range(4):
            rsps.add(responses.GET, _STATUS_URL, status=503, headers={"X-B3-TraceId": "t1"}, body="")
        with pytest.raises(InternalError) as excinfo:
            _client().get_query_status("q1")

    assert excinfo.value.trace_id == "t1"
    assert str(excinfo.value).endswith("\nTRACE-ID: t1")


def test_error_without_a_trace_id_header_is_unchanged():
    err = _execute_expecting_error(400, body="")

    assert err.trace_id is None
    assert str(err) == "Failed to execute query: HTTP 400 Bad Request\nSQLSTATE: HY000"


@pytest.mark.parametrize("value", ["", "   "])
def test_blank_trace_id_header_is_ignored(value):
    err = _execute_expecting_error(400, headers={"X-B3-TraceId": value}, body="")

    assert err.trace_id is None
    assert "TRACE-ID" not in str(err)


def test_trace_id_is_optional_on_error_and_the_http_mapping():
    from salesforce_datacloud_connector.exceptions import map_http_error_to_exception

    assert Error("boom").trace_id is None
    assert map_http_error_to_exception(500, "boom").trace_id is None
    mapped = map_http_error_to_exception(500, "boom", trace_id="t9")
    assert type(mapped) is InternalError
    assert mapped.trace_id == "t9"
    assert str(mapped) == "boom"  # the helper stores the id; the client formats the message
