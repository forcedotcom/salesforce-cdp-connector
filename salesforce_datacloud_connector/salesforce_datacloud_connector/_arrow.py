"""Columnar query results without conversion to Python values."""

import contextvars
from dataclasses import dataclass
from typing import Iterator, Optional, TYPE_CHECKING

import nanoarrow as na

from .api.models import QueryStatus
from .exceptions import OperationalError

if TYPE_CHECKING:
    from .api.protocol import ArrowQueryClient


@dataclass
class ArrowQueryResponse:
    """One HTTP response retained as Arrow arrays with their original batches."""

    array: Optional[na.Array] = None
    status: Optional[QueryStatus] = None

    @classmethod
    def from_arrow_bytes(cls, raw: bytes) -> "ArrowQueryResponse":
        with na.ArrayStream.from_readable(raw) as stream:
            return cls(array=stream.read_all())

    @property
    def returned_rows(self) -> int:
        return len(self.array) if self.array is not None else 0


class ArrowBatchReader(Iterator[na.Array]):
    """Own a completed query and iterate over its columnar record batches.

    Each batch is a nanoarrow struct Array supporting the Arrow C Data
    interface. Batches retained by the caller remain valid after close().
    HTTP responses are buffered one page at a time; this is not incremental
    network streaming within an individual response. Use a with block to
    release the reader's buffers when stopping before the last batch.
    """

    def __init__(self, client: "ArrowQueryClient", response: ArrowQueryResponse):
        if response.status is None:
            raise OperationalError("Query response did not include a query status")
        self._status = response.status
        if not self._status.is_complete():
            self._status = client.poll_until_complete(self._status.query_id)
        if not isinstance(self._status.row_count, int) or self._status.row_count < 0:
            raise OperationalError("Query status has an invalid row count")
        self._client = client
        self._page = response
        self._schema = response.array.schema if response.array is not None else None
        self._schema_signature = bytes(self._schema.serialize()) if self._schema is not None else None
        self._batches = response.array.iter_chunks() if response.array is not None else iter(())
        self._rows_read = 0
        self._closed = False
        self._cancelled = False
        # cancel() may run on another thread, which would not see the caller's
        # request-scoped context (e.g. header_provider values held in ContextVars).
        self._context = contextvars.copy_context()

    @property
    def schema(self) -> Optional[na.Schema]:
        """Schema supplied by the server, available after the first Arrow page."""
        return self._schema

    @property
    def status(self) -> QueryStatus:
        """Final query status, obtained without an additional call when synchronous."""
        return self._status

    @property
    def rowcount(self) -> int:
        """Total row count reported by the completed query."""
        return self._status.row_count

    @property
    def rows_read(self) -> int:
        """Number of rows delivered in batches, without inspecting their values."""
        return self._rows_read

    @property
    def closed(self) -> bool:
        return self._closed

    def __iter__(self) -> "ArrowBatchReader":
        return self

    def __next__(self) -> na.Array:
        if self._closed:
            raise StopIteration
        try:
            while True:
                try:
                    batch = next(self._batches)
                except StopIteration:
                    if self._rows_read == self.rowcount:
                        self.close()
                        raise
                    page = self._client.fetch_arrow_results(self._status.query_id, offset=self._rows_read)
                    if self._cancelled:
                        raise OperationalError("Query was cancelled")
                    self._page = page
                    if not page.returned_rows:
                        raise OperationalError("Arrow results ended before all reported rows were received")
                    schema = page.array.schema
                    signature = bytes(schema.serialize())
                    if self._schema_signature is None:
                        self._schema, self._schema_signature = schema, signature
                    elif signature != self._schema_signature:
                        raise OperationalError("Arrow schema changed between result pages")
                    self._batches = page.array.iter_chunks()
                    continue
                self._rows_read += len(batch)
                if self._rows_read > self.rowcount:
                    raise OperationalError("Arrow results contain more rows than the query status reports")
                return batch
        except Exception as error:
            self.close()
            if self._cancelled and not isinstance(error, (StopIteration, OperationalError)):
                # A page request that was in flight when another thread cancelled the query.
                raise OperationalError("Query was cancelled") from error
            raise

    def cancel(self) -> None:
        """Cancel the query on the server, then close.

        May be called from another thread (e.g. a timeout thread). A ``__next__``
        call in progress on the reading thread then raises OperationalError.
        The cancel request carries the context captured when the reader was created.
        """
        if self._closed:
            return
        self._cancelled = True
        try:
            self._context.run(self._client.cancel_query, self._status.query_id)
        finally:
            self.close()

    def close(self) -> None:
        """Release unread Arrow buffers; already-returned batches keep their ownership."""
        self._closed = True
        self._batches = iter(())
        self._page = None

    def __enter__(self) -> "ArrowBatchReader":
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()
        return False
