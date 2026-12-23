"""
DB-API 2.0 Cursor implementation for Salesforce Data Cloud.

The Cursor class executes queries and manages result retrieval.
"""

import re
import threading
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from .api.client import DataCloudQueryClient
from .api.models import ColumnMetadata, QueryResponse, QueryStatus, ResultChunk
from .exceptions import DataError, Error, InterfaceError, NotSupportedError, OperationalError, ProgrammingError
from .types import build_description_tuple, convert_datacloud_value

# Leading whitespace and SQL comments, which the server ignores before the first keyword.
_LEADING_NOISE = re.compile(r"(?:\s+|/\*.*?\*/|--[^\n]*)*", re.DOTALL)

# Rows asked for per /rows request; the server's byte limit decides the actual page size.
_CHUNK_ROW_LIMIT = 1000000


class _ChunkPrefetch:
    """
    Fetches one result chunk on a background thread, so the wait for it
    overlaps the caller's work on the chunk before it.
    """

    def __init__(self, fetch: Callable[[], ResultChunk], query_id: str, offset: int):
        self.query_id = query_id
        self.offset = offset
        self._chunk: Optional[ResultChunk] = None
        self._error: Optional[BaseException] = None
        self._done = threading.Event()
        # A daemon thread, so a prefetch nobody collects never holds up interpreter exit.
        threading.Thread(target=self._run, args=(fetch,), name="datacloud-prefetch", daemon=True).start()

    def _run(self, fetch: Callable[[], ResultChunk]):
        try:
            self._chunk = fetch()
        except BaseException as e:  # raised again by result(), in the caller's thread
            self._error = e
        finally:
            self._done.set()

    def result(self) -> ResultChunk:
        """Wait for the chunk, and raise whatever fetching it raised."""
        self._done.wait()
        if self._error is not None:
            raise self._error
        assert self._chunk is not None
        return self._chunk


class Cursor:
    """
    DB-API 2.0 Cursor for executing queries and fetching results.

    The cursor manages query execution, result pagination, and type conversion.
    Results are buffered in memory one chunk at a time to minimize memory usage.
    """

    # Cursor attributes per DB-API 2.0
    arraysize = 1  # Default number of rows to fetch with fetchmany()
    # Extension: set True to fetch the next chunk of a multi-chunk result on a
    # background thread while the current one is read. Off by default, because
    # it uses the connection's HTTP session from a second thread and can
    # download one chunk (up to 20 MB) that is never read.
    prefetch = False

    def __init__(self, client: DataCloudQueryClient):
        """
        Initialize cursor.

        Args:
            client: API client for executing queries
        """
        self._client = client
        self._query_id: Optional[str] = None
        self._metadata: List[ColumnMetadata] = []
        self._buffer: List[Sequence[Any]] = []  # Current chunk buffer
        self._buffer_offset: int = 0  # Position in current buffer
        # False when the buffer holds rows decoded from Arrow, which are
        # already tuples of final Python values (see QueryResponse.needs_conversion).
        self._buffer_needs_conversion: bool = True
        self._total_row_count: int = 0  # Total rows in result set
        self._fetched_rows: int = 0  # Total rows fetched from server
        # The next chunk, being fetched in the background (see _start_prefetch).
        self._prefetch: Optional[_ChunkPrefetch] = None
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
        self._prefetch = None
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

        Updates _buffer, _buffer_offset, and _fetched_rows, and starts
        fetching the chunk after it (see _start_prefetch).
        """
        # Calculate offset for next chunk
        offset = self._fetched_rows

        # Check if we've already fetched all rows
        if offset >= self._total_row_count:
            self._buffer = []
            self._buffer_offset = 0
            return

        # Use the prefetched chunk if it is the one needed. If an earlier
        # chunk failed to decode, offset has not moved and the prefetch is
        # for a later chunk, so it is dropped and this chunk fetched again.
        prefetch, self._prefetch = self._prefetch, None
        if prefetch is not None and prefetch.query_id == self._query_id and prefetch.offset == offset:
            chunk = prefetch.result()
        else:
            chunk = self._client.fetch_result_chunk(self._query_id, offset=offset, row_limit=_CHUNK_ROW_LIMIT)

        # The next chunk starts where this one ends, so request it before
        # paying for this one's decode.
        if chunk.row_count:
            self._start_prefetch(offset + chunk.row_count)
        response = chunk.decode()

        # execute() can leave self._metadata empty: under ADAPTIVE transfer
        # mode, a still-running query's initial POST response has no Arrow
        # binary part yet, so there's no schema to read (see
        # DataCloudQueryClient.execute_query). Every /rows page carries its
        # schema, so the first one is the earliest point a schema becomes
        # available -- capture it and rebuild description so
        # cursor.description isn't stuck at None.
        if not self._metadata and response.metadata:
            self._metadata = response.metadata
            self._build_description()

        self._load_buffer(response)
        self._fetched_rows += len(response.data)

    def _start_prefetch(self, offset: int):
        """Start fetching the chunk at offset in the background, if prefetch is on and rows remain."""
        if not self.prefetch or self._query_id is None or offset >= self._total_row_count:
            return
        client, query_id = self._client, self._query_id
        self._prefetch = _ChunkPrefetch(
            lambda: client.fetch_result_chunk(query_id, offset=offset, row_limit=_CHUNK_ROW_LIMIT),
            query_id,
            offset,
        )

    def _load_buffer(self, response: QueryResponse):
        """Make the response's rows the current buffer."""
        self._buffer = response.data
        self._buffer_offset = 0
        self._buffer_needs_conversion = response.needs_conversion

    def _take(self, size: Optional[int]) -> List[Tuple[Any, ...]]:
        """
        Return the next rows, at most size of them, or all remaining rows when
        size is None. Fetches further chunks from the server as needed.
        """
        rows: List[Tuple[Any, ...]] = []
        while size is None or len(rows) < size:
            if self._buffer_offset >= len(self._buffer):
                if self._fetched_rows >= self._total_row_count:
                    break
                self._fetch_next_chunk()
                if not self._buffer:
                    break
            end = len(self._buffer) if size is None else min(len(self._buffer), self._buffer_offset + size - len(rows))
            if self._buffer_needs_conversion:
                # One row at a time, so a value that fails to convert leaves
                # the cursor just past that row, as fetchone() always has.
                while self._buffer_offset < end:
                    row = self._buffer[self._buffer_offset]
                    self._buffer_offset += 1
                    rows.append(self._convert_row(row))
            else:
                rows.extend(self._buffer[self._buffer_offset : end])
                self._buffer_offset = end
        return rows

    def _convert_row(self, row: Sequence[Any]) -> Tuple[Any, ...]:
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
            self._load_buffer(response)
            self._fetched_rows = len(response.data)
            self._start_prefetch(self._fetched_rows)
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

        rows = self._take(1)
        return rows[0] if rows else None

    def fetchmany(self, size: Optional[int] = None) -> List[Tuple[Any, ...]]:
        """
        Fetch the next set of rows from the result set.

        Args:
            size: Number of rows to fetch (default: cursor.arraysize)

        Returns:
            List of row tuples

        Raises:
            InterfaceError: If no query has been executed or cursor is closed
        """
        self._check_closed()
        self._check_query_executed()

        if size is None:
            size = self.arraysize

        return self._take(size)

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

        return self._take(None)

    def close(self):
        """
        Close the cursor.

        The cursor is unusable after this call.
        """
        if not self._closed:
            # Clean up resources. A prefetch still in flight finishes on its
            # own thread and is discarded.
            self._buffer = []
            self._prefetch = None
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
        # Fast path for rows decoded from Arrow: hand out the buffered tuple
        # directly. close() and a new execute() empty the buffer, so a closed
        # or reset cursor still goes through fetchone() and its checks.
        if not self._buffer_needs_conversion and self._buffer_offset < len(self._buffer):
            row = self._buffer[self._buffer_offset]
            self._buffer_offset += 1
            return row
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
