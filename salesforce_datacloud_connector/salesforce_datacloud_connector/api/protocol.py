"""The calls Cursor makes on a query client, independent of the server it talks to."""

from typing import Any, Dict, Optional, Protocol, runtime_checkable

from .._arrow import ArrowQueryResponse
from .models import QueryResponse, QueryStatus


@runtime_checkable
class QueryClient(Protocol):
    def execute_query(
        self, sql: str, parameters: Optional[Dict[str, Any]] = None, settings: Optional[Dict[str, str]] = None
    ) -> QueryResponse: ...

    def get_query_status(self, query_id: str, wait_time_ms: Optional[int] = None) -> QueryStatus: ...

    def fetch_results(self, query_id: str, *args: Any, **kwargs: Any) -> QueryResponse: ...

    def cancel_query(self, query_id: str) -> None: ...

    def poll_until_complete(self, query_id: str, *args: Any, **kwargs: Any) -> QueryStatus: ...


@runtime_checkable
class ArrowQueryClient(QueryClient, Protocol):
    def execute_arrow_query(self, sql: str, parameters=None, settings=None) -> ArrowQueryResponse: ...

    def fetch_arrow_results(self, query_id: str, offset: int = 0, row_limit: int = 1000000) -> ArrowQueryResponse: ...
