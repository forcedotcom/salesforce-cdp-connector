"""
Tests for DB-API 2.0 Cursor.
"""

from decimal import Decimal
from unittest.mock import Mock

import threading

import pyarrow as pa
import pytest

from salesforce_datacloud_connector.api.client import DataCloudQueryClient
from salesforce_datacloud_connector.api.models import ColumnMetadata, QueryResponse, QueryStatus, ResultChunk
from salesforce_datacloud_connector.cursor import Cursor
from salesforce_datacloud_connector.exceptions import (
    DataError,
    Error,
    InterfaceError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
)

from ._arrow_fixtures import build_arrow_ipc_bytes


def create_mock_client():
    """
    Create a mock API client for testing.

    The cursor fetches pages with fetch_result_chunk(); the mock serves each
    one from fetch_results, so tests set up and inspect fetch_results.
    """
    client = Mock(spec=DataCloudQueryClient)

    def fetch_result_chunk(query_id, offset=0, row_limit=1000000):
        return ResultChunk.of(
            client.fetch_results(query_id=query_id, offset=offset, row_limit=row_limit, omit_schema=True)
        )

    client.fetch_result_chunk.side_effect = fetch_result_chunk
    return client


def test_cursor_description_before_execute():
    """Test that description is None before executing a query."""
    client = create_mock_client()
    cursor = Cursor(client)

    assert cursor.description is None


def test_cursor_rowcount_before_execute():
    """Before any execute(), rowcount is -1 per DB-API 2.0."""
    client = create_mock_client()
    cursor = Cursor(client)

    assert cursor.rowcount == -1


def test_rowcount_after_sync_execute():
    """After a synchronous execute(), rowcount reports the server row count."""
    client = create_mock_client()
    cursor = Cursor(client)

    client.execute_query.return_value = QueryResponse(
        data=[["Alice", 30], ["Bob", 25]],
        metadata=[
            ColumnMetadata(name="name", type="Varchar"),
            ColumnMetadata(name="age", type="Numeric", scale=0),
        ],
        returned_rows=2,
        status=QueryStatus(
            query_id="q1",
            completion_status="ResultsProduced",
            progress=1.0,
            row_count=2,
            chunk_count=1,
        ),
    )

    cursor.execute("SELECT name, age FROM users")

    assert cursor.rowcount == 2


def test_rowcount_after_async_execute():
    """After an async execute(), rowcount reflects the final polled row count."""
    client = create_mock_client()
    cursor = Cursor(client)

    client.execute_query.return_value = QueryResponse(
        data=[],
        metadata=[ColumnMetadata(name="name", type="Varchar")],
        returned_rows=0,
        status=QueryStatus(
            query_id="q1",
            completion_status="Running",
            progress=0.5,
            row_count=0,
            chunk_count=0,
        ),
    )
    client.poll_until_complete.return_value = QueryStatus(
        query_id="q1",
        completion_status="Finished",
        progress=1.0,
        row_count=100,
        chunk_count=1,
    )
    client.fetch_results.return_value = QueryResponse(
        data=[["Alice"], ["Bob"]],
        metadata=[],
        returned_rows=2,
    )

    cursor.execute("SELECT name FROM large_table")

    assert cursor.rowcount == 100


def test_rowcount_empty_result():
    """A query that produces zero rows reports rowcount 0, not -1."""
    client = create_mock_client()
    cursor = Cursor(client)

    client.execute_query.return_value = QueryResponse(
        data=[],
        metadata=[ColumnMetadata(name="name", type="Varchar")],
        returned_rows=0,
        status=QueryStatus(
            query_id="q1",
            completion_status="ResultsProduced",
            progress=1.0,
            row_count=0,
            chunk_count=0,
        ),
    )

    cursor.execute("SELECT name FROM users WHERE 1=0")

    assert cursor.rowcount == 0


def test_rowcount_matches_total_across_pagination():
    """rowcount is the full total up front, even before paginated chunks are fetched."""
    client = create_mock_client()
    cursor = Cursor(client)

    client.execute_query.return_value = QueryResponse(
        data=[["Row1"], ["Row2"]],
        metadata=[ColumnMetadata(name="data", type="Varchar")],
        returned_rows=2,
        status=QueryStatus(
            query_id="q1",
            completion_status="ResultsProduced",
            progress=1.0,
            row_count=4,
            chunk_count=2,
        ),
    )
    client.fetch_results.return_value = QueryResponse(
        data=[["Row3"], ["Row4"]],
        metadata=[],
        returned_rows=2,
    )

    cursor.execute("SELECT data FROM table")

    assert cursor.rowcount == 4
    assert len(cursor.fetchall()) == 4
    assert cursor.rowcount == 4


def test_rowcount_reset_after_failed_reexecute_dml_guard():
    """A failed re-execute (DML guard) resets rowcount to -1, not the prior total."""
    client = create_mock_client()
    cursor = Cursor(client)

    client.execute_query.return_value = QueryResponse(
        data=[["Alice"], ["Bob"]],
        metadata=[ColumnMetadata(name="name", type="Varchar")],
        returned_rows=2,
        status=QueryStatus(
            query_id="q1",
            completion_status="ResultsProduced",
            progress=1.0,
            row_count=5,
            chunk_count=1,
        ),
    )

    cursor.execute("SELECT name FROM users")
    assert cursor.rowcount == 5

    with pytest.raises(NotSupportedError):
        cursor.execute("INSERT INTO users VALUES (1, 'x')")

    assert cursor.rowcount == -1


def test_rowcount_reset_after_failed_reexecute_server_error():
    """A failed re-execute (execute_query raising) resets rowcount to -1."""
    client = create_mock_client()
    cursor = Cursor(client)

    client.execute_query.return_value = QueryResponse(
        data=[["Alice"]],
        metadata=[ColumnMetadata(name="name", type="Varchar")],
        returned_rows=1,
        status=QueryStatus(
            query_id="q1",
            completion_status="ResultsProduced",
            progress=1.0,
            row_count=1,
            chunk_count=1,
        ),
    )

    cursor.execute("SELECT name FROM users")
    assert cursor.rowcount == 1

    client.execute_query.side_effect = InterfaceError("boom")
    with pytest.raises(InterfaceError):
        cursor.execute("SELECT bad syntax")

    assert cursor.rowcount == -1


def _paged_response():
    """First page of a 10-row result: 3 rows buffered, 7 still on the server."""
    return QueryResponse(
        data=[[1], [2], [3]],
        metadata=[ColumnMetadata(name="a", type="Numeric", scale=0)],
        returned_rows=3,
        status=QueryStatus(
            query_id="q1",
            completion_status="ResultsProduced",
            progress=1.0,
            row_count=10,
            chunk_count=2,
        ),
    )


def test_failed_reexecute_server_error_clears_previous_result():
    """after execute() raises, the previous result must not stay readable."""
    client = create_mock_client()
    cursor = Cursor(client)
    client.execute_query.return_value = _paged_response()

    cursor.execute("SELECT * FROM generate_series(1, 10) AS a")
    assert cursor.fetchone() == (1,)

    client.execute_query.side_effect = ProgrammingError("syntax error")
    with pytest.raises(ProgrammingError):
        cursor.execute("SELEC 1")

    assert cursor.rowcount == -1
    assert cursor.description is None
    with pytest.raises(InterfaceError):
        cursor.fetchone()
    with pytest.raises(InterfaceError):
        cursor.fetchall()
    client.fetch_results.assert_not_called()


def test_failed_reexecute_dml_guard_clears_previous_result():
    """a DML-guard rejection must also discard the previous result."""
    client = create_mock_client()
    cursor = Cursor(client)
    client.execute_query.return_value = _paged_response()

    cursor.execute("SELECT * FROM generate_series(1, 10) AS a")
    assert cursor.fetchone() == (1,)

    with pytest.raises(NotSupportedError):
        cursor.execute("DELETE FROM t")

    assert cursor.rowcount == -1
    assert cursor.description is None
    with pytest.raises(InterfaceError):
        cursor.fetchall()
    client.fetch_results.assert_not_called()


def test_execute_sync_query():
    """Test executing a query with synchronous response."""
    client = create_mock_client()
    cursor = Cursor(client)

    # Mock response
    client.execute_query.return_value = QueryResponse(
        data=[["Alice", 30], ["Bob", 25]],
        metadata=[
            ColumnMetadata(name="name", type="Varchar", nullable=True),
            ColumnMetadata(name="age", type="Numeric", nullable=False, scale=0),
        ],
        returned_rows=2,
        status=QueryStatus(
            query_id="q1",
            completion_status="ResultsProduced",
            progress=1.0,
            row_count=2,
            chunk_count=1,
        ),
    )

    cursor.execute("SELECT name, age FROM users")

    assert cursor.description is not None
    assert len(cursor.description) == 2
    assert cursor.description[0][0] == "name"  # Column name
    assert cursor.description[1][0] == "age"


def test_execute_async_query():
    """Test executing a query with asynchronous response."""
    client = create_mock_client()
    cursor = Cursor(client)

    # Mock async response
    client.execute_query.return_value = QueryResponse(
        data=[],
        metadata=[ColumnMetadata(name="name", type="Varchar", nullable=True)],
        returned_rows=0,
        status=QueryStatus(
            query_id="q1",
            completion_status="Running",
            progress=0.5,
            row_count=0,
            chunk_count=0,
        ),
    )

    # Mock polling
    client.poll_until_complete.return_value = QueryStatus(
        query_id="q1",
        completion_status="Finished",
        progress=1.0,
        row_count=100,
        chunk_count=1,
    )

    # Mock first chunk fetch
    client.fetch_results.return_value = QueryResponse(
        data=[["Alice"], ["Bob"]],
        metadata=[],
        returned_rows=2,
    )

    cursor.execute("SELECT name FROM large_table")

    # Should have polled until complete
    client.poll_until_complete.assert_called_once_with("q1")


def test_async_execute_recovers_metadata_from_first_fetch_results():
    """A still-running Arrow query's initial POST response can have no
    metadata at all (zero-length body, see DataCloudQueryClient.execute_query).
    cursor.description must not get stuck at None forever, and type
    conversion (e.g. numeric -> int) must still apply once the first
    fetch_results response -- which does carry a schema -- comes back."""
    client = create_mock_client()
    cursor = Cursor(client)

    client.execute_query.return_value = QueryResponse(
        data=[],
        metadata=[],  # no schema yet: query was still running, empty Arrow body
        returned_rows=0,
        status=QueryStatus(
            query_id="q1",
            completion_status="Running",
            progress=0.1,
            row_count=0,
            chunk_count=0,
        ),
    )
    client.poll_until_complete.return_value = QueryStatus(
        query_id="q1",
        completion_status="Finished",
        progress=1.0,
        row_count=1,
        chunk_count=1,
    )
    client.fetch_results.return_value = QueryResponse(
        data=[["Alice", "30"]],
        metadata=[
            ColumnMetadata(name="name", type="varchar"),
            ColumnMetadata(name="age", type="numeric", scale=0),
        ],
        returned_rows=1,
    )

    cursor.execute("SELECT name, age FROM users")

    assert cursor.description is not None
    assert [d[0] for d in cursor.description] == ["name", "age"]

    row = cursor.fetchone()
    assert row == ("Alice", Decimal("30"))
    assert isinstance(row[1], Decimal)


def test_execute_with_parameters():
    """Test executing a parameterized query."""
    client = create_mock_client()
    cursor = Cursor(client)

    client.execute_query.return_value = QueryResponse(
        data=[],
        metadata=[],
        returned_rows=0,
        status=QueryStatus(
            query_id="q1",
            completion_status="ResultsProduced",
            progress=1.0,
            row_count=0,
            chunk_count=0,
        ),
    )

    cursor.execute("SELECT * FROM users WHERE status = :status", {"status": "Active"})

    client.execute_query.assert_called_once()
    args = client.execute_query.call_args
    assert args[0][0] == "SELECT * FROM users WHERE status = :status"
    assert args[0][1] == {"status": "Active"}


def test_execute_passes_settings_to_client():
    """Cursor.execute forwards `settings` to the API client for per-query override."""
    client = create_mock_client()
    cursor = Cursor(client)

    client.execute_query.return_value = QueryResponse(
        data=[],
        metadata=[],
        returned_rows=0,
        status=QueryStatus(
            query_id="q1",
            completion_status="ResultsProduced",
            progress=1.0,
            row_count=0,
            chunk_count=0,
        ),
    )

    cursor.execute("SELECT 1", settings={"time_zone": "UTC"})

    client.execute_query.assert_called_once_with("SELECT 1", None, settings={"time_zone": "UTC"})


@pytest.mark.parametrize("operation", [None, 1, b"SELECT 1", ["SELECT 1"]])
def test_execute_rejects_non_string_sql(operation):
    """A non-string query raises ProgrammingError and never reaches the server."""
    client = create_mock_client()
    cursor = Cursor(client)

    with pytest.raises(ProgrammingError, match="SQL must be a string"):
        cursor.execute(operation)

    client.execute_query.assert_not_called()


def test_execute_non_string_sql_clears_previous_result():
    """A rejected non-string execute() leaves no readable previous result."""
    client = create_mock_client()
    cursor = Cursor(client)
    client.execute_query.return_value = QueryResponse(
        data=[["Alice"]],
        metadata=[ColumnMetadata(name="name", type="Varchar")],
        returned_rows=1,
        status=QueryStatus(
            query_id="q1", completion_status="ResultsProduced", progress=1.0, row_count=1, chunk_count=1
        ),
    )
    cursor.execute("SELECT name FROM users")

    with pytest.raises(ProgrammingError):
        cursor.execute(None)

    assert cursor.description is None
    assert cursor.rowcount == -1
    with pytest.raises(InterfaceError):
        cursor.fetchone()


def test_executemany_rejects_non_string_sql():
    """executemany goes through execute(), so it gets the same check."""
    client = create_mock_client()
    cursor = Cursor(client)

    with pytest.raises(ProgrammingError):
        cursor.executemany(None, [{"a": 1}])


def test_execute_unsupported_operations():
    """Test that DML/DDL operations raise NotSupportedError."""
    client = create_mock_client()
    cursor = Cursor(client)

    unsupported_queries = [
        "INSERT INTO users VALUES (1, 'Alice')",
        "UPDATE users SET name = 'Bob'",
        "DELETE FROM users WHERE id = 1",
        "CREATE TABLE test (id INT)",
        "DROP TABLE test",
        "ALTER TABLE users ADD COLUMN email VARCHAR",
        "TRUNCATE TABLE users",
    ]

    for query in unsupported_queries:
        with pytest.raises(NotSupportedError):
            cursor.execute(query)


@pytest.mark.parametrize(
    "query",
    [
        "/*x*/ DELETE FROM t",
        "-- note\nUPDATE t SET a = 1",
        "  /* a */ /* b */\n-- c\n  insert into t values (1)",
    ],
)
def test_execute_unsupported_operations_behind_comments(query):
    """Leading comments and whitespace do not hide DML/DDL from the client-side guard."""
    client = create_mock_client()

    with pytest.raises(NotSupportedError):
        Cursor(client).execute(query)

    client.execute_query.assert_not_called()


@pytest.mark.parametrize("query", ["/* DELETE */ SELECT 1", "-- DROP TABLE t\nSELECT 1"])
def test_execute_allows_select_with_dml_keyword_in_comment(query):
    """A DML keyword inside a leading comment does not block a SELECT."""
    client = create_mock_client()
    client.execute_query.return_value = QueryResponse(
        data=[[1]],
        metadata=[ColumnMetadata(name="a", type="Integer")],
        returned_rows=1,
        status=QueryStatus(
            query_id="q1", completion_status="ResultsProduced", progress=1.0, row_count=1, chunk_count=1
        ),
    )

    Cursor(client).execute(query)

    client.execute_query.assert_called_once()


def test_fetchone():
    """Test fetchone() method."""
    client = create_mock_client()
    cursor = Cursor(client)

    client.execute_query.return_value = QueryResponse(
        data=[["Alice", 30], ["Bob", 25]],
        metadata=[
            ColumnMetadata(name="name", type="Varchar"),
            ColumnMetadata(name="age", type="Numeric", scale=0),
        ],
        returned_rows=2,
        status=QueryStatus(
            query_id="q1",
            completion_status="ResultsProduced",
            progress=1.0,
            row_count=2,
            chunk_count=1,
        ),
    )

    cursor.execute("SELECT name, age FROM users")

    row1 = cursor.fetchone()
    assert row1 == ("Alice", 30)

    row2 = cursor.fetchone()
    assert row2 == ("Bob", 25)

    row3 = cursor.fetchone()
    assert row3 is None


def test_fetchmany():
    """Test fetchmany() method."""
    client = create_mock_client()
    cursor = Cursor(client)

    client.execute_query.return_value = QueryResponse(
        data=[["Alice"], ["Bob"], ["Charlie"], ["David"]],
        metadata=[ColumnMetadata(name="name", type="Varchar")],
        returned_rows=4,
        status=QueryStatus(
            query_id="q1",
            completion_status="ResultsProduced",
            progress=1.0,
            row_count=4,
            chunk_count=1,
        ),
    )

    cursor.execute("SELECT name FROM users")

    rows = cursor.fetchmany(2)
    assert len(rows) == 2
    assert rows[0] == ("Alice",)
    assert rows[1] == ("Bob",)

    rows = cursor.fetchmany(5)  # Request more than available
    assert len(rows) == 2
    assert rows[0] == ("Charlie",)
    assert rows[1] == ("David",)


def test_fetchall():
    """Test fetchall() method."""
    client = create_mock_client()
    cursor = Cursor(client)

    client.execute_query.return_value = QueryResponse(
        data=[["Alice"], ["Bob"], ["Charlie"]],
        metadata=[ColumnMetadata(name="name", type="Varchar")],
        returned_rows=3,
        status=QueryStatus(
            query_id="q1",
            completion_status="ResultsProduced",
            progress=1.0,
            row_count=3,
            chunk_count=1,
        ),
    )

    cursor.execute("SELECT name FROM users")

    rows = cursor.fetchall()
    assert len(rows) == 3
    assert rows[0] == ("Alice",)
    assert rows[1] == ("Bob",)
    assert rows[2] == ("Charlie",)


def test_fetchall_with_pagination():
    """Test fetchall() with multi-chunk pagination."""
    client = create_mock_client()
    cursor = Cursor(client)

    # Initial response with first chunk
    client.execute_query.return_value = QueryResponse(
        data=[["Row1"], ["Row2"]],
        metadata=[ColumnMetadata(name="data", type="Varchar")],
        returned_rows=2,
        status=QueryStatus(
            query_id="q1",
            completion_status="ResultsProduced",
            progress=1.0,
            row_count=4,  # Total 4 rows
            chunk_count=2,
        ),
    )

    # Second chunk
    client.fetch_results.return_value = QueryResponse(
        data=[["Row3"], ["Row4"]],
        metadata=[],
        returned_rows=2,
    )

    cursor.execute("SELECT data FROM table")

    rows = cursor.fetchall()
    assert len(rows) == 4
    assert rows[2] == ("Row3",)
    assert rows[3] == ("Row4",)


def test_cursor_iteration():
    """Test iterating over cursor results."""
    client = create_mock_client()
    cursor = Cursor(client)

    client.execute_query.return_value = QueryResponse(
        data=[["Alice"], ["Bob"]],
        metadata=[ColumnMetadata(name="name", type="Varchar")],
        returned_rows=2,
        status=QueryStatus(
            query_id="q1",
            completion_status="ResultsProduced",
            progress=1.0,
            row_count=2,
            chunk_count=1,
        ),
    )

    cursor.execute("SELECT name FROM users")

    rows = list(cursor)
    assert len(rows) == 2
    assert rows[0] == ("Alice",)
    assert rows[1] == ("Bob",)


ARROW_PAGES = [
    [(1, "a"), (2, "b"), (3, "c")],
    [(4, "d"), (5, None)],
    [(6, "f")],
]
ARROW_ROWS = [row for page in ARROW_PAGES for row in page]


def _cursor_over_arrow_pages(pages=ARROW_PAGES):
    """A cursor whose query returns the given pages decoded from Arrow, as the
    client does: the first page from execute(), the rest from fetch_results()."""
    fields = [pa.field("n", pa.int64()), pa.field("s", pa.string())]
    total = sum(len(page) for page in pages)
    status = QueryStatus(
        query_id="q1", completion_status="ResultsProduced", progress=1.0, row_count=total, chunk_count=len(pages)
    )
    responses, offset = {}, 0
    for page in pages:
        responses[offset] = QueryResponse.from_arrow_bytes(
            build_arrow_ipc_bytes(fields, page), status=status if offset == 0 else None
        )
        offset += len(page)

    client = create_mock_client()
    client.execute_query.return_value = responses[0]
    client.fetch_results.side_effect = lambda query_id, offset, **kwargs: responses[offset]
    cursor = Cursor(client)
    cursor.execute("SELECT n, s FROM t")
    return cursor


def _drain_with_fetchmany(cursor, size):
    rows = []
    while True:
        batch = cursor.fetchmany(size)
        if not batch:
            return rows
        assert len(batch) <= size
        rows.extend(batch)


def _drain_with_fetchone(cursor):
    rows = []
    while True:
        row = cursor.fetchone()
        if row is None:
            return rows
        rows.append(row)


@pytest.mark.parametrize(
    "drain",
    [
        lambda cursor: cursor.fetchall(),
        lambda cursor: list(cursor),
        _drain_with_fetchone,
        lambda cursor: _drain_with_fetchmany(cursor, 1),
        lambda cursor: _drain_with_fetchmany(cursor, 2),
        lambda cursor: _drain_with_fetchmany(cursor, 4),
        lambda cursor: _drain_with_fetchmany(cursor, 100),
        lambda cursor: [cursor.fetchone(), *cursor.fetchmany(3), next(cursor), *cursor],
    ],
    ids=["fetchall", "iter", "fetchone", "fetchmany1", "fetchmany2", "fetchmany4", "fetchmany100", "mixed"],
)
def test_arrow_rows_are_the_same_through_every_fetch_method(drain):
    """Every fetch method returns the same tuples, across page boundaries."""
    cursor = _cursor_over_arrow_pages()

    rows = drain(cursor)

    assert rows == ARROW_ROWS
    assert all(type(row) is tuple for row in rows)
    assert cursor.fetchone() is None
    assert cursor.fetchmany(5) == []
    assert cursor.fetchall() == []


def test_arrow_rows_skip_per_value_conversion(monkeypatch):
    """Rows decoded from Arrow are returned as they are, without converting each value again."""

    def fail(*args, **kwargs):
        raise AssertionError("Arrow values must not be converted again")

    monkeypatch.setattr("salesforce_datacloud_connector.cursor.convert_datacloud_value", fail)
    cursor = _cursor_over_arrow_pages()

    assert cursor.fetchone() == (1, "a")
    assert cursor.fetchmany(3) == [(2, "b"), (3, "c"), (4, "d")]
    assert next(cursor) == (5, None)
    assert cursor.fetchall() == [(6, "f")]


def test_iterating_a_closed_cursor_raises():
    """The fast iteration path still refuses a closed cursor."""
    cursor = _cursor_over_arrow_pages()
    assert next(cursor) == (1, "a")

    cursor.close()

    with pytest.raises(InterfaceError):
        next(cursor)


def test_iteration_after_reexecute_returns_only_the_new_result():
    """Rows left over from the previous result are not handed out after execute()."""
    cursor = _cursor_over_arrow_pages()
    assert next(cursor) == (1, "a")

    cursor._client.execute_query.return_value = QueryResponse.from_arrow_bytes(
        build_arrow_ipc_bytes([pa.field("n", pa.int64())], [(10,), (11,)]),
        status=QueryStatus(
            query_id="q2", completion_status="ResultsProduced", progress=1.0, row_count=2, chunk_count=1
        ),
    )
    cursor.execute("SELECT n FROM u")

    assert list(cursor) == [(10,), (11,)]


def _cursor_over_string_pages(pages, column_type):
    """A cursor over hand-built rows that still need converting to column_type."""
    total = sum(len(page) for page in pages)
    metadata = [ColumnMetadata(name="c", type=column_type)]
    responses, offset = {}, 0
    for page in pages:
        responses[offset] = QueryResponse(data=page, metadata=metadata, returned_rows=len(page))
        offset += len(page)
    responses[0].status = QueryStatus(
        query_id="q1", completion_status="ResultsProduced", progress=1.0, row_count=total, chunk_count=len(pages)
    )

    client = create_mock_client()
    client.execute_query.return_value = responses[0]
    client.fetch_results.side_effect = lambda query_id, offset, **kwargs: responses[offset]
    cursor = Cursor(client)
    cursor.execute("SELECT c FROM t")
    return cursor


def test_rows_that_need_conversion_are_converted_across_pages():
    cursor = _cursor_over_string_pages([[["1"], ["2"], ["3"]], [["4"], ["5"]]], "integer")

    assert cursor.fetchmany(2) == [(1,), (2,)]
    assert cursor.fetchmany(2) == [(3,), (4,)]
    assert list(cursor) == [(5,)]


@pytest.mark.parametrize(
    "fetch",
    [lambda cursor: cursor.fetchone(), lambda cursor: cursor.fetchmany(5), lambda cursor: cursor.fetchall()],
    ids=["fetchone", "fetchmany", "fetchall"],
)
def test_conversion_error_leaves_the_cursor_after_the_bad_row(fetch):
    """A value that fails to convert raises DataError; the next fetch continues after that row."""
    cursor = _cursor_over_string_pages([[["1"], ["x"], ["3"]], [["4"]]], "integer")
    assert cursor.fetchone() == (1,)

    with pytest.raises(DataError):
        fetch(cursor)

    assert cursor.fetchall() == [(3,), (4,)]


def test_callproc_raises_not_supported():
    """callproc is optional in DB-API 2.0; stored procedures are unsupported."""
    cursor = Cursor(create_mock_client())

    with pytest.raises(NotSupportedError):
        cursor.callproc("my_proc", [1, 2])
    with pytest.raises(NotSupportedError):
        cursor.callproc("my_proc")


def test_setinputsizes_and_setoutputsize_are_noops():
    """The DB-API sizing hooks exist and do nothing."""
    cursor = Cursor(create_mock_client())

    assert cursor.setinputsizes([]) is None
    assert cursor.setinputsizes([None, 10]) is None
    assert cursor.setoutputsize(100) is None
    assert cursor.setoutputsize(100, 0) is None


def test_callproc_and_sizing_hooks_raise_when_closed():
    """Like the other cursor methods, they raise InterfaceError once closed."""
    cursor = Cursor(create_mock_client())
    cursor.close()

    with pytest.raises(InterfaceError):
        cursor.callproc("my_proc")
    with pytest.raises(InterfaceError):
        cursor.setinputsizes([])
    with pytest.raises(InterfaceError):
        cursor.setoutputsize(100)


def test_close_cursor():
    """Test closing a cursor."""
    client = create_mock_client()
    cursor = Cursor(client)

    client.execute_query.return_value = QueryResponse(
        data=[["Alice"]],
        metadata=[ColumnMetadata(name="name", type="Varchar")],
        returned_rows=1,
        status=QueryStatus(
            query_id="q1",
            completion_status="ResultsProduced",
            progress=1.0,
            row_count=1,
            chunk_count=1,
        ),
    )

    cursor.execute("SELECT name FROM users")
    cursor.close()

    # Operations after close should raise InterfaceError
    with pytest.raises(InterfaceError):
        cursor.execute("SELECT 1")

    with pytest.raises(InterfaceError):
        cursor.fetchone()


def test_cancel_query():
    """Test canceling a query."""
    client = create_mock_client()
    cursor = Cursor(client)

    client.execute_query.return_value = QueryResponse(
        data=[],
        metadata=[],
        returned_rows=0,
        status=QueryStatus(
            query_id="q1",
            completion_status="ResultsProduced",
            progress=1.0,
            row_count=0,
            chunk_count=0,
        ),
    )

    cursor.execute("SELECT 1")
    cursor.cancel()

    client.cancel_query.assert_called_once_with("q1")


def _slow_response(state):
    return QueryResponse(
        data=[],
        metadata=[],
        returned_rows=0,
        status=QueryStatus(query_id="q9", completion_status=state, progress=0.0, row_count=0, chunk_count=0),
    )


def test_cancel_during_execute_cancels_the_query_once_its_id_is_known():
    """cancel() before the POST returns is applied when the query id arrives."""
    client = create_mock_client()
    cursor = Cursor(client)
    posted = threading.Event()
    release = threading.Event()

    def blocking_post(*args, **kwargs):
        posted.set()
        assert release.wait(5)
        return _slow_response("Running")

    client.execute_query.side_effect = blocking_post
    errors = []

    def run():
        try:
            cursor.execute("SELECT slow")
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    thread = threading.Thread(target=run)
    thread.start()
    assert posted.wait(5)
    cursor.cancel()  # no query id yet: must not raise
    client.cancel_query.assert_not_called()
    release.set()
    thread.join(5)

    assert len(errors) == 1 and isinstance(errors[0], OperationalError)
    client.cancel_query.assert_called_once_with("q9")
    client.poll_until_complete.assert_not_called()
    assert cursor.description is None
    with pytest.raises(InterfaceError):
        cursor.fetchone()


def test_cancel_during_execute_of_a_finished_query_discards_the_result():
    client = create_mock_client()
    cursor = Cursor(client)

    def post(*args, **kwargs):
        cursor.cancel()
        return _slow_response("ResultsProduced")

    client.execute_query.side_effect = post
    with pytest.raises(OperationalError):
        cursor.execute("SELECT 1")
    client.cancel_query.assert_not_called()
    assert cursor.rowcount == -1


def test_cancel_request_does_not_leak_into_the_next_execute():
    client = create_mock_client()
    cursor = Cursor(client)
    calls = []

    def post(*args, **kwargs):
        if not calls:
            cursor.cancel()
        calls.append(1)
        return _slow_response("ResultsProduced")

    client.execute_query.side_effect = post
    with pytest.raises(OperationalError):
        cursor.execute("SELECT 1")
    cursor.execute("SELECT 1")
    assert cursor.rowcount == 0


def test_failed_server_cancel_still_raises_cancelled_and_clears_the_result():
    """A rejected cancel request must not replace "Query was cancelled" or leave the cursor readable."""
    client = create_mock_client()
    cursor = Cursor(client)

    def post(*args, **kwargs):
        cursor.cancel()
        return _slow_response("Running")

    client.execute_query.side_effect = post
    client.cancel_query.side_effect = OperationalError("query already finished")

    with pytest.raises(OperationalError, match="Query was cancelled") as excinfo:
        cursor.execute("SELECT slow")

    assert excinfo.value.sqlstate == "57014"
    client.cancel_query.assert_called_once_with("q9")
    assert cursor.description is None
    assert cursor.rowcount == -1
    with pytest.raises(InterfaceError):
        cursor.fetchone()


def test_cancel_during_polling_sends_the_cancel_request_for_the_known_query():
    """Once the id is known, cancel() is a plain server cancel; execute() is not interrupted."""
    client = create_mock_client()
    cursor = Cursor(client)
    client.execute_query.return_value = _slow_response("Running")

    def poll(query_id):
        cursor.cancel()
        raise Error("Query was cancelled by the server")

    client.poll_until_complete.side_effect = poll

    with pytest.raises(Error):
        cursor.execute("SELECT slow")

    client.cancel_query.assert_called_once_with("q9")


def test_cancel_with_nothing_executing_raises():
    cursor = Cursor(create_mock_client())
    with pytest.raises(InterfaceError):
        cursor.cancel()


def test_cancel_after_failed_execute_raises():
    client = create_mock_client()
    cursor = Cursor(client)
    client.execute_query.side_effect = ProgrammingError("syntax error")
    with pytest.raises(ProgrammingError):
        cursor.execute("SELEC 1")
    with pytest.raises(InterfaceError):
        cursor.cancel()
    client.cancel_query.assert_not_called()


def test_context_manager():
    """Test cursor as context manager."""
    client = create_mock_client()

    client.execute_query.return_value = QueryResponse(
        data=[["Alice"]],
        metadata=[ColumnMetadata(name="name", type="Varchar")],
        returned_rows=1,
        status=QueryStatus(
            query_id="q1",
            completion_status="ResultsProduced",
            progress=1.0,
            row_count=1,
            chunk_count=1,
        ),
    )

    with Cursor(client) as cursor:
        cursor.execute("SELECT name FROM users")
        row = cursor.fetchone()
        assert row == ("Alice",)

    # Cursor should be closed after exiting context
    with pytest.raises(InterfaceError):
        cursor.fetchone()


def test_fetch_before_execute():
    """Test that fetch methods raise error if no query executed."""
    client = create_mock_client()
    cursor = Cursor(client)

    with pytest.raises(InterfaceError):
        cursor.fetchone()

    with pytest.raises(InterfaceError):
        cursor.fetchall()

    with pytest.raises(InterfaceError):
        cursor.fetchmany(10)


def test_fetch_df_returns_dataframe_when_pandas_present():
    """R6: fetch_df() returns a pandas DataFrame built from the fetched rows + description."""
    import pytest

    pytest.importorskip("pandas")  # only run when the [pandas] extra is installed

    from unittest.mock import Mock
    from salesforce_datacloud_connector.cursor import Cursor

    cursor = Cursor(Mock())
    # Simulate an executed query with results:
    # _check_query_executed() passes when _query_id is not None; _closed defaults to False.
    cursor._query_id = "query123"
    cursor._description = [("name", None, None, None, None, None, None), ("age", None, None, None, None, None, None)]
    cursor.fetchall = Mock(return_value=[("Alice", 30), ("Bob", 25)])

    df = cursor.fetch_df()

    assert list(df.columns) == ["name", "age"]
    assert len(df) == 2
    assert df.iloc[0]["name"] == "Alice"


def test_fetch_df_raises_clear_error_without_pandas():
    """R6: fetch_df() raises an actionable ImportError when pandas is not installed."""
    import builtins
    import pytest
    from unittest.mock import Mock, patch
    from salesforce_datacloud_connector.cursor import Cursor

    cursor = Cursor(Mock())
    cursor._query_id = "query123"
    cursor._description = [("name", None, None, None, None, None, None)]
    cursor.fetchall = Mock(return_value=[("Alice",)])

    real_import = builtins.__import__

    def _no_pandas(name, *args, **kwargs):
        if name == "pandas":
            raise ImportError("No module named 'pandas'")
        return real_import(name, *args, **kwargs)

    with patch("builtins.__import__", side_effect=_no_pandas):
        with pytest.raises(ImportError, match=r"salesforce-datacloud\[pandas\]"):
            cursor.fetch_df()


def test_get_query_status_before_execute():
    """get_query_status() returns None before any query has run."""
    client = create_mock_client()
    cursor = Cursor(client)

    assert cursor.get_query_status() is None


def test_get_query_status_after_sync_execute():
    """For a synchronous query, returns the status from the initial response."""
    client = create_mock_client()
    cursor = Cursor(client)

    status = QueryStatus(
        query_id="q1",
        completion_status="ResultsProduced",
        progress=1.0,
        row_count=2,
        chunk_count=1,
    )
    client.execute_query.return_value = QueryResponse(
        data=[["Alice"], ["Bob"]],
        metadata=[ColumnMetadata(name="name", type="Varchar")],
        returned_rows=2,
        status=status,
    )

    cursor.execute("SELECT name FROM users")

    observed = cursor.get_query_status()
    assert observed is status
    # Non-blocking: get_query_status() must NOT issue a status HTTP call.
    client.get_query_status.assert_not_called()


def test_get_query_status_after_async_poll():
    """For an async query, returns the final polled status, not the initial Running one."""
    client = create_mock_client()
    cursor = Cursor(client)

    client.execute_query.return_value = QueryResponse(
        data=[],
        metadata=[ColumnMetadata(name="name", type="Varchar")],
        returned_rows=0,
        status=QueryStatus(
            query_id="q1",
            completion_status="RUNNING",
            progress=0.1,
            row_count=0,
            chunk_count=0,
        ),
    )
    final = QueryStatus(
        query_id="q1",
        completion_status="Finished",
        progress=1.0,
        row_count=2,
        chunk_count=1,
    )
    client.poll_until_complete.return_value = final
    client.fetch_results.return_value = QueryResponse(
        data=[["Alice"], ["Bob"]],
        metadata=[],
        returned_rows=2,
    )

    cursor.execute("SELECT name FROM huge_table")

    assert cursor.get_query_status() is final
    client.get_query_status.assert_not_called()


def test_get_query_status_after_close_raises():
    """A closed cursor must not return stale status."""
    client = create_mock_client()
    cursor = Cursor(client)

    client.execute_query.return_value = QueryResponse(
        data=[],
        metadata=[],
        returned_rows=0,
        status=QueryStatus(
            query_id="q1",
            completion_status="ResultsProduced",
            progress=1.0,
            row_count=0,
            chunk_count=0,
        ),
    )
    cursor.execute("SELECT 1")
    cursor.close()

    with pytest.raises(InterfaceError):
        cursor.get_query_status()


@pytest.mark.parametrize(
    "column_type, value",
    [
        ("date", "99999-01-01"),
        ("date", "2026-13-45"),
        ("timestamp", "not a timestamp"),
        ("timestamptz", "9999999999-01-01T00:00:00Z"),
        ("integer", "twelve"),
        ("double", "x"),
    ],
)
def test_fetch_with_undecodable_value_raises_data_error(column_type, value):
    """A value that cannot be converted to its column type surfaces as DataError, not ValueError/OverflowError."""
    client = create_mock_client()
    cursor = Cursor(client)
    client.execute_query.return_value = QueryResponse(
        data=[[value]],
        metadata=[ColumnMetadata(name="c", type=column_type)],
        returned_rows=1,
        status=QueryStatus(
            query_id="q1", completion_status="ResultsProduced", progress=1.0, row_count=1, chunk_count=1
        ),
    )

    cursor.execute("SELECT c FROM t")

    with pytest.raises(DataError):
        cursor.fetchall()


def test_async_result_is_fetched_from_offset_zero_after_a_previous_result():
    """A cursor that already read rows must not carry its offset into an async result."""
    client = create_mock_client()
    cursor = Cursor(client)
    meta = [ColumnMetadata(name="a", type="Numeric", scale=0)]

    def status(row_count, state):
        return QueryStatus(query_id="q", completion_status=state, progress=1.0, row_count=row_count, chunk_count=1)

    client.execute_query.return_value = QueryResponse(
        data=[[1], [2]], metadata=meta, returned_rows=2, status=status(2, "ResultsProduced")
    )
    cursor.execute("SELECT 1")
    assert cursor.fetchall() == [(1,), (2,)]

    client.execute_query.return_value = QueryResponse(
        data=[], metadata=[], returned_rows=0, status=status(5, "Running")
    )
    client.poll_until_complete.return_value = status(5, "Finished")
    client.fetch_results.return_value = QueryResponse(
        data=[[i] for i in range(5)], metadata=meta, returned_rows=5, status=status(5, "Finished")
    )
    cursor.execute("SELECT slow")

    assert client.fetch_results.call_args.kwargs["offset"] == 0
    assert cursor.fetchall() == [(i,) for i in range(5)]


def test_execute_without_response_status_raises_operational_error():
    """A response with no status must raise a DB-API error, not AttributeError."""
    client = create_mock_client()
    client.execute_query.return_value = QueryResponse(data=[], metadata=[], returned_rows=0, status=None)
    cursor = Cursor(client)

    with pytest.raises(OperationalError, match="status"):
        cursor.execute("SELECT 1")

    assert cursor.description is None
    client.execute_query.return_value = QueryResponse(
        data=[[1]],
        metadata=[ColumnMetadata(name="x", type="integer")],
        returned_rows=1,
        status=QueryStatus(query_id="q1", completion_status="FINISHED", progress=1.0, row_count=1, chunk_count=1),
    )
    cursor.execute("SELECT 1")
    assert cursor.rowcount == 1


# Prefetching the next chunk


def _client_over_pages(pages, query_id="q1", fetch=None):
    """
    A mock client whose query returns the given pages of one-column rows:
    the first from execute(), the rest from fetch_results(). fetch, if
    given, is called with each requested offset before the page is returned.
    """
    meta = [ColumnMetadata(name="a", type="Numeric", scale=0)]
    status = QueryStatus(
        query_id=query_id,
        completion_status="ResultsProduced",
        progress=1.0,
        row_count=sum(len(page) for page in pages),
        chunk_count=len(pages),
    )
    by_offset, offset = {}, 0
    for page in pages:
        by_offset[offset] = QueryResponse(
            data=[[value] for value in page], metadata=meta, returned_rows=len(page), status=status
        )
        offset += len(page)

    client = create_mock_client()
    client.execute_query.return_value = by_offset[0]

    def fetch_results(query_id, offset, **kwargs):
        if fetch is not None:
            fetch(offset)
        return by_offset[offset]

    client.fetch_results.side_effect = fetch_results
    return client


PREFETCH_PAGES = [[1, 2], [3, 4], [5]]


def _prefetching_cursor(client):
    cursor = Cursor(client)
    cursor.prefetch = True
    return cursor


def _requested_offsets(client):
    return sorted(c.kwargs["offset"] for c in client.fetch_results.call_args_list)


def test_next_page_is_requested_in_the_background_before_it_is_read():
    requested = {offset: threading.Event() for offset in (2, 4)}
    threads = []

    def fetch(offset):
        threads.append(threading.current_thread().name)
        requested[offset].set()

    client = _client_over_pages(PREFETCH_PAGES, fetch=fetch)
    cursor = _prefetching_cursor(client)
    cursor.execute("SELECT a FROM t")

    # Page two is on its way while the caller hasn't asked for a row yet.
    assert requested[2].wait(5)
    assert cursor.fetchmany(2) == [(1,), (2,)]
    assert cursor.fetchall() == [(3,), (4,), (5,)]
    # Each page was requested once, all from the prefetch thread, and none past the end.
    assert _requested_offsets(client) == [2, 4]
    assert threads == ["datacloud-prefetch", "datacloud-prefetch"]


def test_async_query_prefetches_the_page_after_its_first():
    meta = [ColumnMetadata(name="a", type="Numeric", scale=0)]

    def status(state):
        return QueryStatus(query_id="q1", completion_status=state, progress=1.0, row_count=4, chunk_count=2)

    pages = {0: [[1], [2]], 2: [[3], [4]]}
    client = create_mock_client()
    client.execute_query.return_value = QueryResponse(data=[], metadata=[], returned_rows=0, status=status("Running"))
    client.poll_until_complete.return_value = status("Finished")
    client.fetch_results.side_effect = lambda query_id, offset, **kwargs: QueryResponse(
        data=pages[offset], metadata=meta, returned_rows=2, status=status("Finished")
    )
    cursor = _prefetching_cursor(client)
    cursor.execute("SELECT slow")

    assert cursor.fetchall() == [(1,), (2,), (3,), (4,)]
    assert _requested_offsets(client) == [0, 2]


def test_prefetch_is_off_by_default_so_each_page_is_fetched_when_needed_on_the_calling_thread():
    threads = []
    client = _client_over_pages(PREFETCH_PAGES, fetch=lambda offset: threads.append(threading.current_thread()))
    cursor = Cursor(client)
    assert cursor.prefetch is False
    cursor.execute("SELECT a FROM t")

    assert cursor.fetchmany(2) == [(1,), (2,)]
    client.fetch_results.assert_not_called()
    assert cursor.fetchall() == [(3,), (4,), (5,)]
    assert _requested_offsets(client) == [2, 4]
    assert threads == [threading.current_thread()] * 2


def test_single_page_result_starts_no_prefetch():
    client = _client_over_pages([[1, 2]])
    cursor = _prefetching_cursor(client)
    cursor.execute("SELECT a FROM t")

    assert cursor._prefetch is None
    assert cursor.fetchall() == [(1,), (2,)]
    client.fetch_results.assert_not_called()


def test_prefetch_error_is_raised_by_the_fetch_that_needs_the_page_and_then_retried():
    failures = [OperationalError("rows request failed")]

    def fetch(offset):
        if offset == 2 and failures:
            raise failures.pop()

    client = _client_over_pages(PREFETCH_PAGES, fetch=fetch)
    cursor = _prefetching_cursor(client)
    cursor.execute("SELECT a FROM t")

    # The failure stays hidden while the caller reads rows that arrived fine...
    assert cursor.fetchmany(2) == [(1,), (2,)]
    # ...and is raised, in the caller's thread, by the fetch that needs the page.
    with pytest.raises(OperationalError, match="rows request failed"):
        cursor.fetchone()
    # The next fetch asks for the same page again: nothing is skipped.
    assert cursor.fetchall() == [(3,), (4,), (5,)]
    assert _requested_offsets(client) == [2, 2, 4]


def test_prefetch_error_on_a_page_never_read_is_not_raised():
    failed = threading.Event()

    def fetch(offset):
        failed.set()
        raise OperationalError("rows request failed")

    client = _client_over_pages(PREFETCH_PAGES, fetch=fetch)
    cursor = _prefetching_cursor(client)
    cursor.execute("SELECT a FROM t")
    assert failed.wait(5)

    assert cursor.fetchmany(2) == [(1,), (2,)]
    cursor.close()


def test_page_that_fails_to_decode_is_fetched_again_not_skipped():
    client = _client_over_pages(PREFETCH_PAGES)
    serve_page = client.fetch_result_chunk.side_effect
    bad_decodes = [2]

    def fetch_result_chunk(query_id, offset=0, row_limit=1000000):
        chunk = serve_page(query_id, offset=offset, row_limit=row_limit)
        if offset in bad_decodes:
            bad_decodes.remove(offset)

            def fail():
                raise DataError("Cannot decode a result value: date value out of range")

            return ResultChunk(chunk.row_count, fail)
        return chunk

    client.fetch_result_chunk.side_effect = fetch_result_chunk
    cursor = _prefetching_cursor(client)
    cursor.execute("SELECT a FROM t")

    assert cursor.fetchmany(2) == [(1,), (2,)]
    with pytest.raises(DataError):
        cursor.fetchone()
    # The prefetch of the page after the bad one is dropped; the bad page is fetched again.
    assert cursor.fetchall() == [(3,), (4,), (5,)]
    # The dropped prefetch may not have reached the server yet.
    assert _requested_offsets(client) in ([2, 2, 4], [2, 2, 4, 4])


def test_reexecute_discards_the_previous_results_prefetch():
    release = threading.Event()
    first = _client_over_pages(PREFETCH_PAGES, fetch=lambda offset: release.wait(5))
    second = _client_over_pages([[10, 20], [30]], query_id="q2")

    client = create_mock_client()
    client.execute_query.side_effect = [first.execute_query.return_value, second.execute_query.return_value]
    client.fetch_results.side_effect = lambda query_id, offset, **kwargs: (
        first if query_id == "q1" else second
    ).fetch_results(query_id=query_id, offset=offset, **kwargs)
    cursor = _prefetching_cursor(client)
    try:
        cursor.execute("SELECT a FROM t")
        # With prefetch off, q2 starts no prefetch of its own to replace q1's.
        cursor.prefetch = False
        cursor.execute("SELECT a FROM u")

        # q1's page two (same offset) is still in flight; q2's rows don't wait for it or mix with it.
        assert cursor.fetchall() == [(10,), (20,), (30,)]
    finally:
        release.set()


def test_close_with_a_prefetch_in_flight_returns_without_waiting():
    started, release = threading.Event(), threading.Event()

    def fetch(offset):
        started.set()
        release.wait(5)

    cursor = _prefetching_cursor(_client_over_pages(PREFETCH_PAGES, fetch=fetch))
    try:
        cursor.execute("SELECT a FROM t")
        assert started.wait(5)
        cursor.close()
        with pytest.raises(InterfaceError):
            cursor.fetchone()
    finally:
        release.set()


def test_cancel_from_another_thread_ends_a_fetch_waiting_on_a_prefetch():
    """The cancelled query's page fails on the server; that error ends the fetch, not a short result."""
    started, cancelled = threading.Event(), threading.Event()

    def fetch(offset):
        started.set()
        assert cancelled.wait(5)
        raise OperationalError("canceling statement due to user request", sqlstate="57014")

    client = _client_over_pages(PREFETCH_PAGES, fetch=fetch)
    client.cancel_query.side_effect = lambda query_id: cancelled.set()
    cursor = _prefetching_cursor(client)
    cursor.execute("SELECT a FROM t")
    assert started.wait(5)
    errors = []

    def read():
        try:
            cursor.fetchall()
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    reader = threading.Thread(target=read)
    reader.start()
    cursor.cancel()
    reader.join(5)

    assert not reader.is_alive()
    client.cancel_query.assert_called_once_with("q1")
    assert len(errors) == 1 and isinstance(errors[0], OperationalError)
    assert errors[0].sqlstate == "57014"
