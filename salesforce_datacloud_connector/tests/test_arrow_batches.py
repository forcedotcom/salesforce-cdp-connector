"""Columnar retrieval, pagination, and buffer ownership through the public API."""

import gc
import json
from decimal import Decimal
from unittest.mock import patch

import nanoarrow as na
import pyarrow as pa
import pytest
import responses

from salesforce_datacloud_connector import Connection, connect
from salesforce_datacloud_connector.api.client import DataCloudQueryClient
from salesforce_datacloud_connector.api.models import QueryResponse
from salesforce_datacloud_connector.exceptions import (
    InterfaceError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
)

from ._arrow_fixtures import build_arrow_ipc_bytes, build_arrow_ipc_bytes_multi_batch


URL = "https://example.test/api/v3/query"
FIELDS = [pa.field("id", pa.int64()), pa.field("value", pa.decimal128(38, 2))]


def status(rows, completion="RESULTS_PRODUCED"):
    return {"queryId": "q1", "completionStatus": completion, "rowCount": rows, "chunkCount": 1}


def post(raw, rows, completion="RESULTS_PRODUCED", url=URL):
    responses.add(responses.POST, url, body=raw, headers={"x-hyperdb-status": json.dumps(status(rows, completion))})


def connection():
    return Connection(client=DataCloudQueryClient("https://example.test", lambda: "test"))


def rows_of(batches):
    # This independent conversion happens only in the correctness assertions
    return [row for batch in batches for row in zip(*(pa.array(batch).field(i).to_pylist() for i in range(2)))]


@responses.activate
def test_batches_keep_signed_decimals_nulls_and_ownership_without_row_conversion():
    expected = [(1, Decimal("-123.45")), (2, None), (3, Decimal("999999999999999999999999999999999999.99"))]
    post(build_arrow_ipc_bytes_multi_batch(FIELDS, [expected[:2], expected[2:]]), 3)
    with connection() as conn:
        with patch.object(QueryResponse, "from_arrow_bytes", side_effect=AssertionError("row parser called")):
            with patch.object(na.Array, "iter_tuples", side_effect=AssertionError("tuple conversion called")):
                with patch.object(na.Array, "to_pylist", side_effect=AssertionError("Python list conversion called")):
                    with patch.object(na.Array, "iter_py", side_effect=AssertionError("scalar conversion called")):
                        with conn.execute_arrow_query("SELECT id, value FROM t") as reader:
                            batches = list(reader)
                            assert [len(batch) for batch in batches] == [2, 1]
                            assert reader.rows_read == reader.rowcount == 3
                            assert reader.schema.fields[1].scale == 2
                            assert reader.closed
    gc.collect()
    assert rows_of(batches) == expected


@responses.activate
def test_paginated_batches_are_fully_received_at_the_correct_offsets():
    post(build_arrow_ipc_bytes(FIELDS, [(1, Decimal("1.00"))]), 3)
    responses.add(
        responses.GET,
        URL + "/q1/rows",
        body=build_arrow_ipc_bytes_multi_batch(FIELDS, [[(2, Decimal("2.00"))], [(3, Decimal("3.00"))]]),
    )
    with connection() as conn, conn.execute_arrow_query("SELECT id, value FROM t") as reader:
        assert rows_of(list(reader)) == [(1, Decimal("1.00")), (2, Decimal("2.00")), (3, Decimal("3.00"))]
        assert reader.rows_read == 3
    assert "offset=1" in responses.calls[1].request.url
    assert all(call.request.headers["Accept"] == "application/vnd.apache.arrow.stream" for call in responses.calls)


@responses.activate
def test_adaptive_partial_response_waits_for_completion_without_duplicating_rows():
    post(build_arrow_ipc_bytes(FIELDS, [(1, Decimal("1.00"))]), 0, "RUNNING")
    responses.add(responses.GET, URL + "/q1", json=status(2))
    responses.add(responses.GET, URL + "/q1/rows", body=build_arrow_ipc_bytes(FIELDS, [(2, Decimal("2.00"))]))
    with connection() as conn, conn.execute_arrow_query("SELECT id, value FROM t") as reader:
        assert rows_of(list(reader)) == [(1, Decimal("1.00")), (2, Decimal("2.00"))]
        assert reader.status.is_complete()
    assert "offset=1" in responses.calls[2].request.url


@responses.activate
def test_empty_adaptive_response_fetches_schema_and_rows_after_polling():
    post(b"", 0, "RUNNING")
    responses.add(responses.GET, URL + "/q1", json=status(1))
    responses.add(responses.GET, URL + "/q1/rows", body=build_arrow_ipc_bytes(FIELDS, [(1, None)]))
    with connection() as conn, conn.execute_arrow_query("SELECT id, value FROM t") as reader:
        assert rows_of(list(reader)) == [(1, None)]
        assert reader.schema.fields[0].name == "id"
    assert "offset=0" in responses.calls[2].request.url


@responses.activate
def test_empty_result_retains_schema():
    post(build_arrow_ipc_bytes(FIELDS, []), 0)
    with connection() as conn, conn.execute_arrow_query("SELECT id, value FROM t WHERE false") as reader:
        assert sum(len(batch) for batch in reader) == 0
        assert reader.schema.fields[1].precision == 38
    assert len(responses.calls) == 1


@responses.activate
def test_close_connection_releases_reader_but_retained_batches_remain_valid():
    post(build_arrow_ipc_bytes_multi_batch(FIELDS, [[(1, Decimal("-1.00"))], [(2, None)]]), 2)
    conn = connection()
    reader = conn.execute_arrow_query("SELECT id, value FROM t")
    first = next(reader)
    conn.close()
    assert reader.closed
    with pytest.raises(StopIteration):
        next(reader)
    gc.collect()
    assert rows_of([first]) == [(1, Decimal("-1.00"))]


@responses.activate
def test_early_end_and_schema_change_fail_instead_of_silently_returning_partial_results():
    post(build_arrow_ipc_bytes(FIELDS, [(1, None)]), 2)
    responses.add(responses.GET, URL + "/q1/rows", body=build_arrow_ipc_bytes(FIELDS, []))
    with connection() as conn, conn.execute_arrow_query("SELECT id, value FROM t") as reader:
        with pytest.raises(OperationalError, match="before all reported rows"):
            list(reader)
        assert reader.closed
    post(build_arrow_ipc_bytes(FIELDS, [(1, None)]), 2)
    responses.add(
        responses.GET, URL + "/q1/rows", body=build_arrow_ipc_bytes([pa.field("different", pa.int32())], [(2,)])
    )
    with connection() as conn, conn.execute_arrow_query("SELECT id, value FROM t") as reader:
        with pytest.raises(OperationalError, match="schema changed"):
            list(reader)


@responses.activate
def test_more_rows_than_reported_are_rejected():
    post(build_arrow_ipc_bytes(FIELDS, [(1, None)]), 0)
    with connection() as conn, conn.execute_arrow_query("SELECT id, value FROM t") as reader:
        with pytest.raises(OperationalError, match="more rows"):
            list(reader)


@responses.activate
def test_malformed_ipc_is_a_driver_error():
    post(b"<html>not Arrow</html>", 1)
    with connection() as conn, pytest.raises(OperationalError, match="not a valid Arrow stream"):
        conn.execute_arrow_query("SELECT 1")


@responses.activate
def test_local_endpoint_reuses_parameters_settings_and_database_attachments():
    post(build_arrow_ipc_bytes(FIELDS, []), 0, url="http://localhost:7483/v3/query")
    with connect(
        auth_type="none",
        tenant_endpoint="http://localhost:7483",
        databases=[{"path": "/data/a.hyper", "alias": "a"}],
        query_settings={"user": "tableau_internal_user"},
    ) as conn:
        with conn.execute_arrow_query("SELECT :value", {"value": 7}, settings={"time_zone": "UTC"}) as reader:
            assert list(reader) == []
    body = json.loads(responses.calls[0].request.body)
    assert body["sql"] == "SELECT ?"
    assert body["parameters"][0]["value"] == "7"
    assert body["settings"] == {"user": "tableau_internal_user", "time_zone": "UTC"}
    assert body["databases"] == [{"path": "/data/a.hyper", "alias": "a"}]


def test_input_validation_closed_connections_and_unsupported_clients():
    conn = connection()
    with pytest.raises(ProgrammingError):
        conn.execute_arrow_query(None)
    with pytest.raises(NotSupportedError):
        conn.execute_arrow_query(" /* comment */ CREATE TABLE t (i INT)")
    conn.close()
    with pytest.raises(InterfaceError):
        conn.execute_arrow_query("SELECT 1")
    with Connection(client=object()) as custom, pytest.raises(NotSupportedError, match="does not support Arrow"):
        custom.execute_arrow_query("SELECT 1")


@responses.activate
def test_cancel_stops_the_query_on_the_server_and_closes_the_reader():
    post(build_arrow_ipc_bytes(FIELDS, [(1, None)]), 2)
    responses.add(responses.DELETE, URL + "/q1", status=200)
    with connection() as conn, conn.execute_arrow_query("SELECT id, value FROM t") as reader:
        reader.cancel()
        assert reader.closed
        reader.cancel()  # a second cancel is a no-op
        with pytest.raises(StopIteration):
            next(reader)
    assert [call.request.method for call in responses.calls] == ["POST", "DELETE"]


@responses.activate
def test_fetch_arrow_results_treats_out_of_range_and_empty_pages_as_empty():
    client = DataCloudQueryClient("https://example.test", lambda: "test")
    header = json.dumps(
        {
            "queryId": None,
            "completionStatus": "ERROR",
            "chunkCount": 0,
            "rowCount": 0,
            "error": {
                "error": "HY000",
                "message": "Request out of range",
                "details": {"customerDetail": "x", "errorSource": "User", "position": {"startPosition": 1}},
            },
        }
    )
    responses.add(responses.GET, URL + "/q1/rows", status=400, body="", headers={"x-hyperdb-status": header})
    assert client.fetch_arrow_results("q1", offset=10).array is None
    responses.replace(responses.GET, URL + "/q1/rows", body=b"")
    assert client.fetch_arrow_results("q1", offset=10).array is None


def test_reader_rejects_a_response_without_status_or_with_an_invalid_row_count():
    from salesforce_datacloud_connector._arrow import ArrowBatchReader
    from salesforce_datacloud_connector._arrow import ArrowQueryResponse
    from salesforce_datacloud_connector.api.models import QueryStatus

    with pytest.raises(OperationalError, match="did not include a query status"):
        ArrowBatchReader(None, ArrowQueryResponse())
    bad = ArrowQueryResponse(status=QueryStatus("q1", "RESULTS_PRODUCED", 1.0, -1, 1))
    with pytest.raises(OperationalError, match="invalid row count"):
        ArrowBatchReader(None, bad)


@responses.activate
def test_driver_errors_from_arrow_parsing_are_not_rewrapped():
    from salesforce_datacloud_connector._arrow import ArrowQueryResponse

    post(build_arrow_ipc_bytes(FIELDS, []), 0)
    with patch.object(ArrowQueryResponse, "from_arrow_bytes", side_effect=InterfaceError("already a driver error")):
        with connection() as conn, pytest.raises(InterfaceError, match="already a driver error"):
            conn.execute_arrow_query("SELECT 1")


@responses.activate
def test_cancel_from_another_thread_interrupts_a_page_fetch_in_flight_and_keeps_context():
    import contextvars
    import threading

    trace = contextvars.ContextVar("trace", default="none")
    post(build_arrow_ipc_bytes(FIELDS, [(1, None)]), 2)
    fetching, release = threading.Event(), threading.Event()

    def slow_page(request):
        fetching.set()
        release.wait(5)
        return 200, {}, build_arrow_ipc_bytes(FIELDS, [(2, None)])

    responses.add_callback(responses.GET, URL + "/q1/rows", callback=slow_page)
    cancel_headers = []

    def record(request):
        cancel_headers.append(request.headers.get("x-b3-traceid"))
        return 200, {}, ""

    responses.add_callback(responses.DELETE, URL + "/q1", callback=record)
    client = DataCloudQueryClient("https://example.test", lambda: "test")
    original = client._get_headers
    client._get_headers = lambda accept="application/json": {**original(accept), "x-b3-traceid": trace.get()}
    outcome = []
    with Connection(client=client) as conn:
        trace.set("req-1")
        reader = conn.execute_arrow_query("SELECT id, value FROM t")
        assert len(next(reader)) == 1

        def read():
            try:
                next(reader)
            except Exception as error:
                outcome.append(error)

        thread = threading.Thread(target=read)
        thread.start()
        assert fetching.wait(5)
        canceller = threading.Thread(target=reader.cancel)  # a fresh thread has the default context
        canceller.start()
        canceller.join(5)
        release.set()
        thread.join(5)
    assert cancel_headers == ["req-1"]
    assert len(outcome) == 1 and isinstance(outcome[0], OperationalError) and "cancelled" in str(outcome[0])


@responses.activate
def test_transport_error_after_cancel_is_reported_as_cancelled():
    post(build_arrow_ipc_bytes(FIELDS, [(1, None)]), 2)
    responses.add(responses.DELETE, URL + "/q1", status=200)
    with connection() as conn, conn.execute_arrow_query("SELECT id, value FROM t") as reader:
        next(reader)
        reader._cancelled = True  # as set by cancel() on another thread mid-request
        with patch.object(reader._client, "fetch_arrow_results", side_effect=ConnectionError("reset")):
            with pytest.raises(OperationalError, match="cancelled"):
                next(reader)
