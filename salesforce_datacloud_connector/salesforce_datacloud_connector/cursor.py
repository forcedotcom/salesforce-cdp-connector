"""
DB-API 2.0 Cursor implementation for Salesforce Data Cloud.

The Cursor class executes queries and manages result retrieval.
"""

import operator
import re
import threading
from typing import Any, Dict, List, Optional, Tuple

from .api.client import DataCloudQueryClient
from .api.models import ColumnMetadata, QueryStatus
from .exceptions import DataError, Error, InterfaceError, NotSupportedError, OperationalError, ProgrammingError
from .types import build_description_tuple, convert_datacloud_value

# Leading whitespace and SQL comments, which the server ignores before the first keyword.
_LEADING_NOISE = re.compile(r"(?:\s+|/\*.*?\*/|--[^\n]*)*", re.DOTALL)


def _check_row_count(name: str, value: Any, minimum: int) -> int:
    """Return value as an int if it is an integer of at least minimum, else raise ProgrammingError."""
    # bool is an int subclass, but True/False as a row count is a caller error.
    if isinstance(value, bool):
        raise ProgrammingError(f"{name} must be an int, got bool")
    # operator.index accepts what range() did before this check (int, numpy integers)
    # and rejects str, float and other non-integers.
    try:
        count = operator.index(value)
    except TypeError:
        raise ProgrammingError(f"{name} must be an int, got {type(value).__name__}") from None
    if count < minimum:
        raise ProgrammingError(f"{name} must be at least {minimum}, got {count}")
    return count


class Cursor:
    """
    DB-API 2.0 Cursor for executing queries and fetching results.

    The cursor manages query execution, result pagination, and type conversion.
    Results are buffered in memory one chunk at a time to minimize memory usage.
    """

    def __init__(self, client: DataCloudQueryClient):
        """
        Initialize cursor.

        Args:
            client: API client for executing queries
        """
        self._client = client
        self._arraysize: int = 1  # DB-API 2.0 default
        self._query_id: Optional[str] = None
        self._metadata: List[ColumnMetadata] = []
        self._buffer: List[List[Any]] = []  # Current chunk buffer
        self._buffer_offset: int = 0  # Position in current buffer
        self._total_row_count: int = 0  # Total rows in result set
        self._fetched_rows: int = 0  # Total rows fetched from server
        self._description: Optional[List[Tuple]] = None
        self._rowcount: int = -1
        self._closed: bool = False
        # Latest QueryStatus observed on this cursor — refreshed by execute()
        # and by the polling loop. Returned by get_query_status() without an
        # extra HTTP call.
        self._query_status: Optional[QueryStatus] = None
        # cancel() is called from another thread while execute() is blocked in
        # the query POST. The lock guards the three fields below, which let
        # cancel() ask an in-flight execute() to stop once the server has
        # returned a query id.
        self._cancel_lock = threading.Lock()
        self._executing: bool = False
        self._cancel_requested: bool = False

    @property
    def description(self) -> Optional[List[Tuple]]:
        """
        DB-API 2.0 cursor.description attribute.

        Returns a list of 7-element tuples describing result columns:
        (name, type_code, display_size, internal_size, precision, scale, null_ok)

        Returns:
            List of column description tuples, or None if no query executed
        """
        return self._description

    @property
    def rowcount(self) -> int:
        """
        Total rows in the result set after execute(), or -1 before any query
        has been executed (DB-API 2.0).
        """
        return self._rowcount

    @property
    def arraysize(self) -> int:
        """
        Number of rows fetchmany() returns when called without a size (DB-API 2.0).

        Defaults to 1. Setting it to anything but an int of at least 1 raises
        ProgrammingError and keeps the previous value.
        """
        return self._arraysize

    @arraysize.setter
    def arraysize(self, value: int) -> None:
        self._arraysize = _check_row_count("arraysize", value, minimum=1)

    def _check_closed(self):
        """Raise InterfaceError if cursor is closed."""
        if self._closed:
            raise InterfaceError("Cursor is closed")

    def _check_query_executed(self):
        """Raise InterfaceError if no query has been executed."""
        if self._query_id is None:
            raise InterfaceError("No query has been executed")

    def _reset_result(self):
        """Forget the previous result so a new or failed execute() cannot expose it."""
        self._query_id = None
        self._query_status = None
        self._metadata = []
        self._description = None
        self._buffer = []
        self._buffer_offset = 0
        self._total_row_count = 0
        self._fetched_rows = 0
        self._rowcount = -1

    def _build_description(self):
        """Build cursor.description from metadata."""
        if not self._metadata:
            self._description = None
        else:
            self._description = [build_description_tuple(col.__dict__) for col in self._metadata]

    def _fetch_next_chunk(self):
        """
        Fetch the next chunk of results from the server.

        Updates _buffer, _buffer_offset, and _fetched_rows.
        """
        # Calculate offset for next chunk
        offset = self._fetched_rows

        # Check if we've already fetched all rows
        if offset >= self._total_row_count:
            self._buffer = []
            self._buffer_offset = 0
            return

        # Fetch chunk from server. omit_schema is requested but the server
        # does not currently honor it (see DataCloudQueryClient.fetch_results),
        # so metadata is always present here -- which is exactly what lets us
        # recover it below when execute()'s initial POST had none.
        response = self._client.fetch_results(
            query_id=self._query_id,
            offset=offset,
            row_limit=1000000,  # Large limit, server determines actual chunk
            omit_schema=True,
        )

        # execute() can leave self._metadata empty: under ADAPTIVE transfer
        # mode, a still-running query's initial POST response has no Arrow
        # binary part yet, so there's no schema to read (see
        # DataCloudQueryClient.execute_query). This first fetch_results call
        # is the earliest point a schema becomes available -- capture it and
        # rebuild description so cursor.description isn't stuck at None.
        if not self._metadata and response.metadata:
            self._metadata = response.metadata
            self._build_description()

        # Update buffer
        self._buffer = response.data
        self._buffer_offset = 0
        self._fetched_rows += len(response.data)

    def _convert_row(self, row: List[Any]) -> Tuple[Any, ...]:
        """
        Convert a row from API format to Python types.

        Args:
            row: Raw row data from API

        Returns:
            Tuple of converted values
        """
        converted = []
        for i, value in enumerate(row):
            if i < len(self._metadata):
                col = self._metadata[i]
                try:
                    converted_value = convert_datacloud_value(value, col.type, col.precision, col.scale)
                except ValueError as e:
                    raise DataError(f"Column {col.name!r}: {e}") from e
                converted.append(converted_value)
            else:
                converted.append(value)
        return tuple(converted)

    def execute(
        self,
        operation: str,
        parameters: Optional[Dict[str, Any]] = None,
        settings: Optional[Dict[str, Any]] = None,
    ) -> "Cursor":
        """
        Execute a SQL query.

        Args:
            operation: SQL query string. May contain :name placeholders
                (paramstyle="named"); these are rewritten to v3 positional
                parameters before the request is sent.
            parameters: Named parameters dict (e.g., {"param": "value"})
            settings: Per-call query settings (e.g. {"time_zone": "UTC"}),
                merged over the connection-level defaults; per-call wins on
                collision, and a value of None drops that setting for this call

        Returns:
            Self (allows chaining)

        Raises:
            ProgrammingError: For SQL syntax errors, or if operation is not a string
            NotSupportedError: For unsupported operations (DML/DDL in V1)
            InterfaceError: If cursor is closed
        """
        self._check_closed()

        # Reset before anything can fail, so a rejected or failed execute()
        # leaves no readable result and an async result is fetched from offset 0.
        self._reset_result()

        # A non-string query (None, int, bytes, ...) is a caller error, like a blank
        # query, and must not escape as AttributeError/TypeError from .strip() below.
        if not isinstance(operation, str):
            raise ProgrammingError(f"SQL must be a string, got {type(operation).__name__}")

        # Check for unsupported operations (V1 is read-only)
        operation_upper = _LEADING_NOISE.sub("", operation, count=1).upper()
        if any(
            operation_upper.startswith(cmd)
            for cmd in ("INSERT", "UPDATE", "DELETE", "CREATE", "DROP", "ALTER", "TRUNCATE")
        ):
            raise NotSupportedError("V1 driver is read-only. DML/DDL operations are not supported.")

        with self._cancel_lock:
            self._executing = True
            self._cancel_requested = False
        try:
            return self._run_query(operation, parameters, settings)
        finally:
            with self._cancel_lock:
                self._executing = False
                self._cancel_requested = False

    def _run_query(
        self, operation: str, parameters: Optional[Dict[str, Any]], settings: Optional[Dict[str, Any]]
    ) -> "Cursor":
        response = self._client.execute_query(operation, parameters, settings=settings)
        if response.status is None:
            raise OperationalError("Query response did not include a query status")

        # The server returns the query id only when the POST returns, so a
        # cancel() issued before that point could not reach the query. Honour
        # it now: stop the query if it is still running and fail the execute().
        with self._cancel_lock:
            self._query_id = response.status.query_id
            cancelled = self._cancel_requested
        if cancelled:
            try:
                if not response.status.is_complete():
                    self._client.cancel_query(self._query_id)
            except Error:
                # Best effort: the query may have finished in the meantime. The
                # caller asked for a cancel, so report that rather than this error.
                pass
            finally:
                self._reset_result()
            raise OperationalError("Query was cancelled", sqlstate="57014")

        # Store metadata
        self._metadata = response.metadata
        self._total_row_count = response.status.row_count
        self._query_status = response.status
        self._build_description()

        # Handle sync vs async responses
        if response.status.is_complete():
            # Synchronous response - data is already available
            self._buffer = response.data
            self._buffer_offset = 0
            self._fetched_rows = len(response.data)
        else:
            # Asynchronous response - need to poll until complete
            final_status = self._client.poll_until_complete(self._query_id)
            self._total_row_count = final_status.row_count
            self._query_status = final_status

            # Fetch first chunk
            self._fetch_next_chunk()

        self._rowcount = self._total_row_count

        return self

    def executemany(self, operation: str, seq_of_parameters: List[Dict[str, Any]]):
        """
        Execute a query multiple times with different parameters.

        Note: This is not optimized in V1 - it simply calls execute() in a loop.

        Args:
            operation: SQL query string
            seq_of_parameters: List of parameter dicts

        Raises:
            Whatever execute() raises for a parameter set (e.g. NotSupportedError for
            DML/DDL, ProgrammingError for a non-string query).
        """
        self._check_closed()

        # V1: Simple implementation (not optimized)
        for parameters in seq_of_parameters:
            self.execute(operation, parameters)

    def callproc(self, procname: str, parameters: Optional[Any] = None):
        """
        Call a stored procedure (DB-API 2.0, optional).

        Data Cloud has no stored procedures, so this always raises.

        Args:
            procname: Name of the stored procedure
            parameters: Procedure parameters (unused)

        Raises:
            NotSupportedError: Always
            InterfaceError: If cursor is closed
        """
        self._check_closed()
        raise NotSupportedError("Stored procedures are not supported.")

    def setinputsizes(self, sizes: Any) -> None:
        """
        DB-API 2.0 hook to pre-declare parameter sizes. This driver does not
        need them, so the call is accepted and ignored.

        Raises:
            InterfaceError: If cursor is closed
        """
        self._check_closed()

    def setoutputsize(self, size: int, column: Optional[int] = None) -> None:
        """
        DB-API 2.0 hook to set a column buffer size. This driver does not
        need it, so the call is accepted and ignored.

        Raises:
            InterfaceError: If cursor is closed
        """
        self._check_closed()

    def fetchone(self) -> Optional[Tuple[Any, ...]]:
        """
        Fetch the next row from the result set.

        Returns:
            Tuple of column values, or None if no more rows

        Raises:
            InterfaceError: If no query has been executed or cursor is closed
        """
        self._check_closed()
        self._check_query_executed()

        # Check if we need to fetch next chunk
        if self._buffer_offset >= len(self._buffer):
            # Current buffer exhausted, try to fetch next chunk
            if self._fetched_rows < self._total_row_count:
                self._fetch_next_chunk()
            else:
                # No more data
                return None

        # Check if buffer is empty (no more data)
        if not self._buffer:
            return None

        # Get row from buffer
        row = self._buffer[self._buffer_offset]
        self._buffer_offset += 1

        # Convert and return
        return self._convert_row(row)

    def fetchmany(self, size: Optional[int] = None) -> List[Tuple[Any, ...]]:
        """
        Fetch the next set of rows from the result set.

        Args:
            size: Number of rows to fetch (default: cursor.arraysize). 0 returns
                an empty list without reading a row.

        Returns:
            List of row tuples

        Raises:
            InterfaceError: If no query has been executed or cursor is closed
            ProgrammingError: If size is not an int or is negative; no rows are consumed
        """
        self._check_closed()
        self._check_query_executed()

        if size is None:
            size = self._arraysize
        else:
            size = _check_row_count("size", size, minimum=0)

        rows = []
        for _ in range(size):
            row = self.fetchone()
            if row is None:
                break
            rows.append(row)

        return rows

    def fetchall(self) -> List[Tuple[Any, ...]]:
        """
        Fetch all remaining rows from the result set.

        Warning: For large result sets, this may consume significant memory.

        Returns:
            List of all remaining row tuples

        Raises:
            InterfaceError: If no query has been executed or cursor is closed
        """
        self._check_closed()
        self._check_query_executed()

        rows = []
        while True:
            row = self.fetchone()
            if row is None:
                break
            rows.append(row)

        return rows

    def close(self):
        """
        Close the cursor.

        The cursor is unusable after this call.
        """
        if not self._closed:
            # Clean up resources
            self._buffer = []
            self._metadata = []
            self._query_id = None
            self._closed = True

    def cancel(self):
        """
        Cancel the currently executing query (extension method).

        This is an extension to DB-API 2.0.

        May be called from another thread while execute() is running. The
        server only reports a query id when the initial request returns (up to
        about 60 seconds for a query that is still running), so a cancel()
        issued earlier is recorded and applied as soon as the id is known:
        the query is cancelled on the server and execute() raises
        OperationalError. A query that finishes within that window is
        therefore cancelled locally only (its result is discarded).

        Once the id is known, cancel() only sends the cancel request to the
        server. An execute() that is already polling is not interrupted; it
        ends when the server reports the cancelled query.

        Raises:
            InterfaceError: If no query has been executed or cursor is closed
        """
        self._check_closed()
        with self._cancel_lock:
            query_id = self._query_id
            if query_id is None and self._executing:
                self._cancel_requested = True
                return
        if query_id is None:
            raise InterfaceError("No query has been executed")

        self._client.cancel_query(query_id)

    def get_query_status(self) -> Optional[QueryStatus]:
        """
        Return the most recently observed QueryStatus for this cursor's query.

        Non-blocking — does not issue an extra HTTP call. The status is
        refreshed when `execute()` runs and after the async polling loop
        completes. In off-core Query v3 the status is parsed from the
        `x-hyperdb-status` response header and exposes: ``query_id``,
        ``completion_status``, ``progress``, ``row_count``, ``chunk_count``,
        ``expiration_time``.

        Returns:
            The latest QueryStatus, or None if no query has been executed.

        Example:
            cursor.execute("SELECT ...")
            for _ in cursor:
                pass
            status = cursor.get_query_status()
            print(status.row_count, status.progress)
        """
        self._check_closed()
        return self._query_status

    def fetch_df(self):
        """
        Fetch all results as a pandas DataFrame (extension method).

        This is an extension to DB-API 2.0.

        Returns:
            pandas.DataFrame with query results

        Raises:
            ImportError: If pandas is not installed
            InterfaceError: If no query has been executed or cursor is closed
        """
        self._check_closed()
        self._check_query_executed()

        try:
            import pandas as pd
        except ImportError as e:
            raise ImportError(
                "pandas is required for fetch_df(). Install with: pip install salesforce-datacloud[pandas]"
            ) from e

        # Fetch all rows
        rows = self.fetchall()

        # Get column names from description
        if self._description:
            columns = [desc[0] for desc in self._description]
        else:
            columns = None

        # Create DataFrame
        return pd.DataFrame(rows, columns=columns)

    def __iter__(self):
        """
        Allow iteration over cursor results.

        Example:
            for row in cursor:
                print(row)
        """
        return self

    def __next__(self) -> Tuple[Any, ...]:
        """
        Get next row for iteration.

        Raises:
            StopIteration: When no more rows
        """
        row = self.fetchone()
        if row is None:
            raise StopIteration
        return row

    def __enter__(self):
        """Context manager entry."""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        self.close()
        return False
