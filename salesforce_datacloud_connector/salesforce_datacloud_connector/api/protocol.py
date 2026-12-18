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


@runtime_checkable
class TransactionalQueryClient(QueryClient, Protocol):
    """A client whose server keeps a transaction open across requests.

    begin_transaction() returns the session token of a new transaction.
    Connection passes the latest token as ``session_token`` to execute_query
    (and to execute_arrow_query when the client has it) only while a transaction
    is open, so the keyword never reaches a client that does not implement this.
    Each final QueryStatus.session_token is the token for the next statement;
    a successful status without one means the transaction block ended.
    """

    def execute_query(
        self,
        sql: str,
        parameters: Optional[Dict[str, Any]] = None,
        settings: Optional[Dict[str, str]] = None,
        *,
        session_token: Optional[str] = None,
    ) -> QueryResponse: ...

    def begin_transaction(self) -> str: ...

    def commit_transaction(self, session_token: str) -> None: ...

    def rollback_transaction(self, session_token: str) -> None: ...
