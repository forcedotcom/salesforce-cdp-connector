"""
DB-API 2.0 Connection implementation for Salesforce Data Cloud.

The Connection class manages the database connection and creates cursors.
"""

import contextlib
import threading
import weakref
from dataclasses import dataclass
from typing import Callable, Dict, Iterator, List, Optional, Tuple, TypeVar

from ._arrow import ArrowBatchReader
from .api.client import DataCloudQueryClient
from .api.models import QueryStatus
from .api.protocol import ArrowQueryClient, QueryClient, TransactionalQueryClient
from .cursor import Cursor, check_sql_operation, client_supports_writes
from .exceptions import Error, InterfaceError, InternalError, NotSupportedError, OperationalError, ProgrammingError
from .http_options import HttpOptions
from .metadata import DataCloudTable

_T = TypeVar("_T")

# How long close() waits for a statement running on another thread before it gives
# up on rolling back (the server's transaction expiry then cleans up).
_CLOSE_WAIT_SECONDS = 5.0


@dataclass
class _Transaction:
    """A server-side transaction this connection has open."""

    # The latest session token the server returned for it.
    token: str
    # Set when a statement in the transaction raised. The token is kept, since
    # the failed block still needs a ROLLBACK. Like PostgreSQL, the driver
    # refuses further statements and turns commit() into a rollback.
    failed: bool = False


class Connection:
    """
    DB-API 2.0 Connection for Salesforce Data Cloud.

    The connection manages authentication and creates cursor instances for
    executing queries.
    """

    def __init__(
        self,
        token_provider=None,  # Type: DataCloudTokenExchanger (import avoided for circular dep)
        dataspace: Optional[str] = None,
        workload: Optional[str] = None,
        user_agent: Optional[str] = None,
        query_settings: Optional[Dict[str, str]] = None,
        http: Optional[HttpOptions] = None,
        client: Optional[QueryClient] = None,
        autocommit: bool = True,
    ):
        """
        Initialize connection.

        Args:
            token_provider: DataCloudTokenExchanger instance (wraps core authenticator).
                Not needed when a ready-made client is passed.
            dataspace: Data space name (default: "default")
            workload: Optional workload name for logging/debugging
            user_agent: Optional caller identifier appended to the driver's
                User-Agent header (e.g. "my-app/1.0")
            query_settings: Connection-wide default query settings (e.g. {"time_zone": "UTC"}),
                merged into every cursor.execute() call on this connection. See
                https://tableau.github.io/hyper-db/docs/hyper-api/connection#connection-settings
            http: Transport options (session, timeout, TLS verification, proxies)
                for query requests
            client: A ready-made QueryClient (e.g. LocalClient). When given,
                token_provider and http are not used.
            autocommit: When True (the default) every statement commits on its
                own. False needs a client with transaction support
                (TransactionalQueryClient, e.g. LocalClient); see the autocommit
                property.

        Note: Use the connect() factory function instead of instantiating directly.
        """
        self._token_provider = token_provider
        self._dataspace = dataspace
        self._workload = workload
        self._user_agent = user_agent
        self._closed = False
        # Cursors handed out by this connection, so close() can invalidate them.
        self._cursors: "weakref.WeakSet[Cursor]" = weakref.WeakSet()
        self._arrow_readers: "weakref.WeakSet[ArrowBatchReader]" = weakref.WeakSet()

        if client is None:
            if token_provider is None:
                raise ValueError("Connection needs a token_provider or a client")
            client = DataCloudQueryClient(
                tenant_endpoint=token_provider.get_tenant_endpoint(),
                auth_token_getter=token_provider.get_cdp_token,
                on_unauthorized=token_provider.invalidate_token,
                http=http,
                dataspace=dataspace,
                workload=workload,
                user_agent=user_agent,
                query_settings=query_settings,
            )
        self._client = client

        # With autocommit off, one statement at a time: each completes before the
        # next is sent on the transaction, and commit()/rollback() wait for it.
        # Taken before _txn_lock, never after.
        self._statement_lock = threading.Lock()
        # Guards _txn and _autocommit; held across begin_transaction().
        self._txn_lock = threading.Lock()
        self._txn: Optional[_Transaction] = None
        self._autocommit = True
        if autocommit is not True:
            self.autocommit = autocommit

    def _check_closed(self):
        """Raise InterfaceError if connection is closed."""
        if self._closed:
            raise InterfaceError("Connection is closed")

    def cursor(self) -> Cursor:
        """
        Create a new cursor for executing queries.

        Returns:
            Cursor instance

        Raises:
            InterfaceError: If connection is closed
        """
        self._check_closed()
        cursor = Cursor(self._client, connection=self)
        self._cursors.add(cursor)
        return cursor

    def execute_arrow_query(self, operation: str, parameters=None, *, settings=None) -> ArrowBatchReader:
        """Execute SQL and return a context-managed iterator of Arrow batches.

        Buffers retain Arrow types and are never converted to Python rows.
        Named parameters, query settings, the read-only guard and transactions
        behave as with Cursor.execute(): with autocommit off the query runs in
        the connection's open transaction. The call waits for query completion;
        iteration fetches any remaining pages. Draining the reader receives all
        rows into the client.
        """
        self._check_closed()
        check_sql_operation(operation, writable=client_supports_writes(self._client))
        if not isinstance(self._client, ArrowQueryClient):
            raise NotSupportedError("This query client does not support Arrow batch retrieval")
        client = self._client

        def run(extra: Dict[str, str]) -> Tuple[ArrowBatchReader, QueryStatus]:
            response = client.execute_arrow_query(operation, parameters, settings=settings, **extra)
            # The reader waits for completion here, so a failed query fails the
            # transaction and its final status carries the next session token.
            reader = ArrowBatchReader(client, response)
            return reader, reader.status

        reader = self._run_in_transaction(run)
        self._arrow_readers.add(reader)
        return reader

    @property
    def autocommit(self) -> bool:
        """Whether each statement commits on its own (default True).

        Set it to False to group statements: the first statement after that, or
        after commit()/rollback(), opens a transaction on the server. Every
        cursor and execute_arrow_query() call of this connection then runs in
        it until commit() or rollback(). close() rolls it back.

        Raises (on assignment):
            NotSupportedError: Setting False on a client without transaction
                support (e.g. the Data Cloud client)
            ProgrammingError: Changing the value while a transaction is open,
                or assigning a non-bool
            InterfaceError: If connection is closed
        """
        return self._autocommit

    @autocommit.setter
    def autocommit(self, value: bool) -> None:
        self._check_closed()
        if not isinstance(value, bool):
            raise ProgrammingError(f"autocommit must be a bool, got {type(value).__name__}")
        if not value and not isinstance(self._client, TransactionalQueryClient):
            raise NotSupportedError("This query client does not support transactions; autocommit must stay True")
        with self._txn_lock:
            if value != self._autocommit and self._txn is not None:
                raise ProgrammingError(
                    "Cannot change autocommit while a transaction is open; call commit() or rollback() first"
                )
            self._autocommit = value

    def _run_in_transaction(self, statement: Callable[[Dict[str, str]], Tuple[_T, QueryStatus]]) -> _T:
        """Run one statement, in the open transaction when autocommit is off.

        statement gets the keyword arguments to pass to the client's execute
        call and returns (result, final status) once the statement completed.
        With autocommit on it gets {}, so a client without transaction support
        is called exactly as before. With it off, statements run one at a time
        with {"session_token": ...}: the first opens the transaction, and the
        token is replaced from each successful final status. Any exception marks
        the transaction failed but keeps its token, because the driver cannot
        tell whether the server aborted the block, and ROLLBACK still needs it.
        """
        if self._autocommit:
            return statement({})[0]
        with self._statement_lock:
            txn = self._open_transaction()
            try:
                result, status = statement({"session_token": txn.token})
            except BaseException:
                txn.failed = True
                raise
            with self._txn_lock:
                if status.session_token is not None:
                    txn.token = status.session_token
                elif self._txn is txn:
                    # A successful status without a token: the server ended the block.
                    self._txn = None
            return result

    def _open_transaction(self) -> _Transaction:
        """Return the open transaction, beginning one if needed. Called under _statement_lock."""
        with self._txn_lock:
            self._check_closed()
            if self._txn is None:
                self._txn = _Transaction(self._client.begin_transaction())
            elif self._txn.failed:
                raise InternalError(
                    "Current transaction is aborted; call rollback() before running more statements",
                    sqlstate="25P02",
                )
            return self._txn

    def _take_transaction(self) -> Optional[_Transaction]:
        """Detach the open transaction, so the next statement starts a new one."""
        with self._txn_lock:
            txn, self._txn = self._txn, None
        return txn

    def _rollback_quietly(self, session_token: str) -> None:
        """Best-effort rollback for cleanup paths that already have an outcome to report."""
        try:
            self._client.rollback_transaction(session_token)
        except Error:
            pass

    def close(self):
        """
        Close the connection.

        The connection is unusable after this call. An open transaction is
        rolled back (best effort: if a statement is still running on another
        thread after a short wait, the server's transaction expiry cleans up
        instead). All cursors created from it
        are closed too (using them raises InterfaceError), and the HTTP session
        the driver created for this connection is closed so its sockets are
        released. A session supplied by the caller through HttpOptions is left
        open because the caller owns it.
        """
        if self._closed:
            return
        self._closed = True
        for cursor in list(self._cursors):
            cursor.close()
        self._cursors.clear()
        for reader in list(self._arrow_readers):
            reader.close()
        self._arrow_readers.clear()
        # PEP 249: closing without commit() rolls back. Errors are ignored so the
        # session below is still released.
        if self._statement_lock.acquire(timeout=_CLOSE_WAIT_SECONDS):
            try:
                txn = self._take_transaction()
                if txn is not None:
                    self._rollback_quietly(txn.token)
            finally:
                self._statement_lock.release()
        http = getattr(self._client, "_http", None)
        if http is not None and http.owns_session:
            http.session.close()

    def commit(self):
        """
        Commit the open transaction, if any.

        With autocommit on (the default) each statement has already committed,
        so there is nothing to do. Whatever the outcome, the transaction is over
        afterwards and the next statement starts a new one.

        Raises:
            InterfaceError: If connection is closed
            OperationalError: If a statement in the transaction failed, so it
                was rolled back instead (SQLSTATE 40000); if the server rejected
                the commit, e.g. a write conflict (SQLSTATE 40001: rerun the
                whole transaction); or if no response arrived, so the outcome is
                unknown (SQLSTATE 08007)
            DatabaseError: Any other error the server returns for the commit
        """
        self._check_closed()
        with self._statement_lock:  # wait for a statement still running on another thread
            txn = self._take_transaction()
            if txn is None:
                return
            if txn.failed:
                self._rollback_quietly(txn.token)
                raise OperationalError("Transaction was rolled back because a statement in it failed", sqlstate="40000")
            try:
                self._client.commit_transaction(txn.token)
            except Error as error:
                if error.sqlstate != "08007":
                    # The commit was refused, which can leave a failed block that
                    # still needs ROLLBACK. Not after 08007: the outcome is unknown,
                    # and a rollback must not be mistaken for the answer.
                    self._rollback_quietly(txn.token)
                raise

    def rollback(self):
        """
        Roll back the open transaction, if any.

        With autocommit on (the default) there is never an open transaction, so
        there is nothing to do. The transaction is over afterwards even if this
        raises, and the next statement starts a new one.

        Raises:
            InterfaceError: If connection is closed
            DatabaseError: If the server fails the rollback, e.g. because the
                transaction already expired
        """
        self._check_closed()
        with self._statement_lock:  # wait for a statement still running on another thread
            txn = self._take_transaction()
            if txn is not None:
                self._client.rollback_transaction(txn.token)

    @contextlib.contextmanager
    def transaction(self) -> Iterator["Connection"]:
        """Run a block in one transaction: commit when it ends, roll back if it raises.

        Turns autocommit off for the block and restores it afterwards. An error
        from the rollback is dropped so the block's own exception propagates.

        Example:
            with conn.transaction():
                cur.execute("INSERT INTO t VALUES (1)")
                cur.execute("UPDATE u SET n = n + 1")

        Raises:
            ProgrammingError: If a transaction is already open
            NotSupportedError: If the client does not support transactions
        """
        self._check_closed()
        if self._txn is not None:
            raise ProgrammingError("A transaction is already open; call commit() or rollback() first")
        previous = self._autocommit
        self.autocommit = False
        try:
            yield self
        except BaseException:
            try:
                self.rollback()
            except Error:
                pass
            raise
        else:
            self.commit()
        finally:
            if not self._closed and self._txn is None:
                self.autocommit = previous

    def list_tables(
        self,
        schema_pattern: Optional[str] = None,
        table_name_pattern: Optional[str] = None,
        table_types: Optional[List[str]] = None,
    ) -> List[DataCloudTable]:
        """
        List tables using pg_catalog queries.

        Args:
            schema_pattern: SQL LIKE pattern for schema filtering (e.g., "public", "sales%")
            table_name_pattern: SQL LIKE pattern for table name filtering
            table_types: List of table types to include (e.g., ["TABLE", "VIEW"])
                         If None, returns all user table types

        Returns:
            List of DataCloudTable objects with table and column metadata.

        Raises:
            InterfaceError: If connection is closed
            ProgrammingError: For SQL syntax errors
            OperationalError: For network failures
        """
        self._check_closed()
        cursor = self.cursor()
        try:
            from ._metadata_pg import list_tables_pg

            return list_tables_pg(
                cursor,
                schema_pattern=schema_pattern,
                table_name_pattern=table_name_pattern,
                table_types=table_types,
                dataspace=self._dataspace,
            )
        finally:
            cursor.close()

    def get_table_metadata(
        self,
        table_name: str,
        schema: Optional[str] = None,
    ) -> Optional[DataCloudTable]:
        """
        Get complete metadata for a specific table using pg_catalog queries.

        Args:
            table_name: Table name (required). Can be unqualified ("Account") or
                        qualified ("public.Account")
            schema: Schema name. If provided, searches only that schema.
                    If None and table_name is unqualified, searches all user schemas.
                    If table_name is qualified, schema must be omitted or match
                    the qualifier.

        Returns:
            DataCloudTable object with full column metadata, or None if table not found.

        Raises:
            InterfaceError: If connection is closed
            ProgrammingError: If multiple tables match an unqualified name, or if
                              table_name is qualified with a schema different from schema
            OperationalError: For network failures
        """
        self._check_closed()

        # Parse schema.table if qualified
        parsed_schema = schema
        parsed_table = table_name
        if "." in table_name:
            parts = table_name.split(".", 1)
            if schema is not None and schema != parts[0]:
                raise ProgrammingError(
                    f"Conflicting schemas: table_name {table_name!r} is qualified with schema {parts[0]!r} "
                    f"but schema={schema!r} was also given. Use one or the other."
                )
            parsed_schema = parts[0]
            parsed_table = parts[1]

        cursor = self.cursor()
        try:
            from ._metadata_pg import get_table_metadata_pg

            return get_table_metadata_pg(
                cursor, schema=parsed_schema, table_name=parsed_table, dataspace=self._dataspace
            )
        finally:
            cursor.close()

    def __enter__(self):
        """Context manager entry."""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        self.close()
        return False

    # Additional properties for introspection
    @property
    def dataspace(self) -> str:
        """Get the configured data space name."""
        return self._dataspace

    @property
    def workload(self) -> Optional[str]:
        """Get the configured workload name."""
        return self._workload

    @property
    def user_agent(self) -> Optional[str]:
        """Get the configured caller User-Agent identifier."""
        return self._user_agent

    @property
    def closed(self) -> bool:
        """Check if connection is closed."""
        return self._closed
