"""
DB-API 2.0 Connection implementation for Salesforce Data Cloud.

The Connection class manages the database connection and creates cursors.
"""

import contextlib
import threading
import weakref
from dataclasses import dataclass
from typing import Callable, Dict, Iterator, List, Optional, TypeVar

from .api.client import DataCloudQueryClient
from .api.models import QueryStatus
from .cursor import Cursor
from .exceptions import Error, InterfaceError, InternalError, OperationalError, ProgrammingError
from .http_options import HttpOptions
from .metadata import DataCloudTable

_T = TypeVar("_T")

# How long close() waits for a statement running on another thread before it gives
# up on rolling back (the server's transaction expiry then cleans up).
_CLOSE_WAIT_SECONDS = 5.0


@dataclass
class _Transaction:
    """A server-side transaction this connection has open, in its session."""

    # Set when a statement in the transaction raised. The session token is kept,
    # since the failed block still needs a ROLLBACK. Like PostgreSQL, the driver
    # refuses further statements and turns commit() into a rollback.
    failed: bool = False


def _required(token: Optional[str]) -> str:
    """The session token of an open transaction; BEGIN and every statement in it returned one."""
    if token is None:
        raise InternalError("The open transaction has no session token")
    return token


def _check_autocommit(value) -> None:
    if not isinstance(value, bool):
        raise ProgrammingError(f"autocommit must be a bool, got {type(value).__name__}")


class Connection:
    """
    DB-API 2.0 Connection for Salesforce Data Cloud.

    The connection manages authentication and creates cursor instances for
    executing queries.
    """

    def __init__(
        self,
        token_provider,  # Type: DataCloudTokenExchanger (import avoided for circular dep)
        dataspace: Optional[str] = None,
        workload: Optional[str] = None,
        user_agent: Optional[str] = None,
        query_settings: Optional[Dict[str, str]] = None,
        http: Optional[HttpOptions] = None,
        *,
        autocommit: bool = True,
    ):
        """
        Initialize connection.

        Args:
            token_provider: DataCloudTokenExchanger instance (wraps core authenticator)
            dataspace: Data space name (default: "default")
            workload: Optional workload name for logging/debugging
            user_agent: Optional caller identifier appended to the driver's
                User-Agent header (e.g. "my-app/1.0")
            query_settings: Connection-wide default query settings (e.g. {"time_zone": "UTC"}),
                merged into every cursor.execute() call on this connection. See
                https://tableau.github.io/hyper-db/docs/hyper-api/connection#connection-settings
            http: Transport options (session, timeout, TLS verification, proxies)
                for query requests
            autocommit: When True (the default) every statement commits on its
                own. False groups statements into a transaction; see the
                autocommit property.

        Raises:
            ProgrammingError: If autocommit is not a bool (checked before the
                token provider is asked for the tenant endpoint)

        Note: Use the connect() factory function instead of instantiating directly.
        """
        _check_autocommit(autocommit)
        self._token_provider = token_provider
        self._dataspace = dataspace
        self._workload = workload
        self._user_agent = user_agent
        self._closed = False
        # Cursors handed out by this connection, so close() can invalidate them.
        self._cursors: "weakref.WeakSet[Cursor]" = weakref.WeakSet()

        # Create API client with v3 parameters
        self._client = DataCloudQueryClient(
            tenant_endpoint=token_provider.get_tenant_endpoint(),
            auth_token_getter=token_provider.get_cdp_token,
            on_unauthorized=token_provider.invalidate_token,
            http=http,
            dataspace=dataspace,
            workload=workload,
            user_agent=user_agent,
            query_settings=query_settings,
        )

        # In a server session, one statement at a time: each completes before the
        # next is sent with the session token, and commit()/rollback() wait for it.
        # Taken before _txn_lock, never after.
        self._statement_lock = threading.Lock()
        # Guards _txn, _autocommit, _in_transaction_block and _session_token; held
        # across begin_transaction().
        self._txn_lock = threading.Lock()
        self._txn: Optional[_Transaction] = None
        self._autocommit = autocommit
        # True for the whole of a transaction() block, including before its first
        # statement opens the server transaction (when _txn is still None).
        self._in_transaction_block = False
        # The session token from the latest final status that carried one, sent
        # with the next statement (autocommit or not), BEGIN, COMMIT and ROLLBACK.
        # None when there is no server session, or a final status showed that no
        # session state remains.
        self._session_token: Optional[str] = None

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

    @property
    def autocommit(self) -> bool:
        """Whether each statement commits on its own (default True).

        Set it to False to group statements: the first statement after that, or
        after commit()/rollback(), opens a transaction on the server. Every
        cursor of this connection then runs in it until commit() or rollback().
        close() rolls it back. Data Cloud connections stay read-only, so a
        transaction groups reads.

        The isolation level is READ COMMITTED: each statement sees the data
        committed before it started, so two statements in one transaction can
        see different data if another session commits in between. There is no
        snapshot shared by the whole transaction.

        A transaction runs in a server session. The server decides whether the
        session outlives it: if the final status of commit() or rollback()
        carries a session token, later statements, autocommit ones included,
        run in that session, so session state such as SET values is kept;
        otherwise the session ends with the transaction. A failed statement
        does not end the session: the next request sends the token the failed
        statement's status carried, or the current one if it carried none or
        there was no status (for example a network error). Sessions can
        disappear, for example when they expire: BEGIN then starts a new one,
        and any other statement raises (SQLSTATE 08003) and the next one runs
        without a session. Statements in a session run one at a time, even
        across threads.

        Raises (on assignment):
            ProgrammingError: Changing the value while a transaction is open or
                inside a transaction() block, or assigning a non-bool
            InterfaceError: If connection is closed
        """
        return self._autocommit

    @autocommit.setter
    def autocommit(self, value: bool) -> None:
        self._check_closed()
        _check_autocommit(value)
        with self._txn_lock:
            if value != self._autocommit:
                if self._in_transaction_block:
                    raise ProgrammingError("Cannot change autocommit inside a transaction() block")
                if self._txn is not None:
                    raise ProgrammingError(
                        "Cannot change autocommit while a transaction is open; call commit() or rollback() first"
                    )
            self._autocommit = value

    def _run_statement(self, statement: Callable[[Optional[str], Callable[[QueryStatus], None]], _T]) -> _T:
        """Run one statement in the connection's session, and in the open transaction when autocommit is off.

        statement(session_token, completed) sends the statement with
        session_token (None: outside any session) and calls completed() with
        its final status as soon as it has one, before fetching rows. The
        session token from that status is kept then, so a later failure, such
        as a failed row fetch, cannot leave the connection with an older one.

        With autocommit on and no session, the statement runs as without
        sessions, side by side with others. One that starts a session (SET with
        the query setting v3_session_support=true) leaves its token for the
        next statements. Once there is a session, statements run one at a time
        with its token, and each final status replaces it; a status without one
        means no session state remains. If the server reports the session gone
        (SQLSTATE 08003), the token is dropped and the error raised, so the next
        statement runs without a session.

        A statement that fails keeps the session: the error's session_token,
        from the failed statement's status, replaces the token if the status
        carried one; otherwise (no status, as after a network error, or a status
        without a token) the current token stays.

        With autocommit off, the first statement opens the transaction, and
        every final status must carry a token. Any exception marks the
        transaction failed but keeps the token, because the driver cannot tell
        whether the server aborted the block, and ROLLBACK still needs it.

        Raises:
            OperationalError: In a transaction, if a statement succeeded but its
                final status has no session token. A query service that ignores
                the session-token header answers like that, so the statement may
                have run outside the transaction; the transaction is marked failed.
        """
        with self._txn_lock:
            no_session = self._autocommit and self._session_token is None
        if no_session:
            try:
                return statement(None, self._adopt_session)
            except Error as error:
                self._adopt_session_token(error.session_token)
                raise
        with self._statement_lock:
            with self._txn_lock:
                autocommit, token = self._autocommit, self._session_token
            if autocommit:
                try:
                    return statement(token, lambda status: self._continue_session(token, status.session_token))
                except Error as error:
                    if error.session_token is not None:
                        # The statement failed, but the session goes on with this token.
                        self._continue_session(token, error.session_token)
                    elif error.sqlstate == "08003":
                        # The session is gone (expired, or its server restarted), and
                        # its state with it: forget the token, so the next statement
                        # runs without one instead of failing the same way.
                        self._forget_session(token)
                    raise
            txn = self._open_transaction()
            with self._txn_lock:
                token = self._session_token
            try:
                return statement(token, self._continue_transaction)
            except BaseException as error:
                txn.failed = True
                if isinstance(error, Error) and error.session_token is not None:
                    # ROLLBACK goes with the token the failed statement's status carried.
                    self._set_session_token(error.session_token)
                raise

    def _adopt_session(self, status: QueryStatus) -> None:
        """Keep the token of a session started by a statement sent without one."""
        self._adopt_session_token(status.session_token)

    def _adopt_session_token(self, token: Optional[str]) -> None:
        """Keep token if the connection has no session.

        Statements sent without a token run side by side, so a session another
        statement started meanwhile, or a transaction, is never replaced.
        """
        with self._txn_lock:
            if self._session_token is None:
                self._session_token = token

    def _continue_session(self, sent_token: Optional[str], token: Optional[str]) -> None:
        """Keep the token an autocommit statement's status carries. Called under _statement_lock."""
        if sent_token is None:
            # The session ended before this statement was sent.
            self._adopt_session_token(token)
        else:
            self._set_session_token(token)

    def _continue_transaction(self, status: QueryStatus) -> None:
        """Keep the token of a statement in the transaction. Called under _statement_lock."""
        if status.session_token is None:
            raise OperationalError(
                "The statement's status carried no session token, so it may have run outside the "
                "transaction; the transaction is marked failed, call rollback()"
            )
        self._set_session_token(status.session_token)

    def _set_session_token(self, token: Optional[str]) -> None:
        with self._txn_lock:
            self._session_token = token

    def _forget_session(self, token: Optional[str]) -> None:
        """Drop the kept session token if it is still token, after the server reported the session gone."""
        with self._txn_lock:
            if self._session_token == token:
                self._session_token = None

    def _take_session_token(self) -> Optional[str]:
        """Return the session token and forget it, for COMMIT and ROLLBACK.

        The caller keeps the token their final status carries. If none arrives,
        the next statement starts a new session.
        """
        with self._txn_lock:
            token, self._session_token = self._session_token, None
        return token

    def _open_transaction(self) -> _Transaction:
        """Return the open transaction, beginning one if needed. Called under _statement_lock."""
        with self._txn_lock:
            self._check_closed()
            if self._txn is None:
                self._begin()
                self._txn = _Transaction()
            elif self._txn.failed:
                raise InternalError(
                    "Current transaction is aborted; call rollback() before running more statements",
                    sqlstate="25P02",
                )
            return self._txn

    def _begin(self) -> None:
        """Run BEGIN in the connection's session, if it has one, and keep the token it returns.

        Called under both locks. If the server reports the kept session gone
        (SQLSTATE 08003), a BEGIN without a token starts a new session. Any
        other failure is raised and keeps the session: the next BEGIN sends the
        token the failed BEGIN's status carried, or the kept one.
        """
        token, self._session_token = self._session_token, None
        if token is not None:
            try:
                self._session_token = self._client.begin_transaction(token)
                return
            except Error as error:
                if error.session_token is not None or error.sqlstate != "08003":
                    self._session_token = error.session_token or token
                    raise
        try:
            self._session_token = self._client.begin_transaction()
        except Error as error:
            self._session_token = error.session_token
            raise

    def _take_transaction(self) -> Optional[_Transaction]:
        """Detach the open transaction, so the next statement starts a new one."""
        with self._txn_lock:
            txn, self._txn = self._txn, None
        return txn

    def _rollback_quietly(self, session_token: Optional[str]) -> None:
        """Best-effort rollback for cleanup paths that already have an outcome to report.

        Called under _statement_lock, after _take_session_token(). Keeps the token
        the ROLLBACK returns; after a failed ROLLBACK the next statement starts a
        new session, even if the error carried a token: the transaction may still
        be open in the old one, and later statements would run in it.
        """
        try:
            self._set_session_token(self._client.rollback_transaction(_required(session_token)))
        except Error:
            pass

    def close(self):
        """
        Close the connection.

        The connection is unusable after this call. An open transaction is
        rolled back (best effort: if a statement is still running on another
        thread after a short wait, the server's transaction expiry cleans up
        instead). All cursors created from it are closed too (using them raises InterfaceError), and the HTTP session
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
        # PEP 249: closing without commit() rolls back. Errors are ignored so the
        # session below is still released.
        if self._statement_lock.acquire(timeout=_CLOSE_WAIT_SECONDS):
            try:
                txn = self._take_transaction()
                if txn is not None:
                    self._rollback_quietly(self._take_session_token())
                self._set_session_token(None)
            finally:
                self._statement_lock.release()
        http = self._client._http
        if http.owns_session:
            http.session.close()

    def commit(self):
        """
        Commit the open transaction, if any.

        With autocommit on (the default) each statement has already committed,
        so there is nothing to do. Whatever the outcome, the transaction is over
        afterwards and the next statement starts a new one.

        Raises:
            InterfaceError: If connection is closed
            ProgrammingError: Inside a transaction() block, which commits when it ends
            OperationalError: If a statement in the transaction failed, so it
                was rolled back instead (SQLSTATE 40000); if the server rejected
                the commit, e.g. a conflict (SQLSTATE 40001: rerun the whole
                transaction); or if the commit's final status could not be
                obtained, so the outcome is unknown (SQLSTATE 08007). After
                08007 nothing is rolled back, and the next statement starts a
                new session.
            DatabaseError: Any other error the server returns for the commit
        """
        self._check_closed()
        if self._in_transaction_block:
            raise ProgrammingError("Cannot call commit() inside a transaction() block; the block commits when it ends")
        self._commit()

    def _commit(self):
        self._check_closed()
        with self._statement_lock:  # wait for a statement still running on another thread
            txn = self._take_transaction()
            if txn is None:
                return
            token = self._take_session_token()
            if txn.failed:
                self._rollback_quietly(token)
                raise OperationalError("Transaction was rolled back because a statement in it failed", sqlstate="40000")
            try:
                # No token back (or 08007, outcome unknown): the next statement starts a new session.
                self._set_session_token(self._client.commit_transaction(_required(token)))
            except Error as error:
                if error.sqlstate != "08007":
                    # The commit was refused, which can leave a failed block that
                    # still needs ROLLBACK, sent with the token the refusal carried,
                    # if any. Not after 08007: the outcome is unknown, and a
                    # rollback must not be mistaken for the answer.
                    self._rollback_quietly(error.session_token or token)
                raise

    def rollback(self):
        """
        Roll back the open transaction, if any.

        With autocommit on (the default) there is never an open transaction, so
        there is nothing to do. The transaction is over afterwards even if this
        raises, and the next statement starts a new one.

        Raises:
            InterfaceError: If connection is closed
            ProgrammingError: Inside a transaction() block, which rolls back if
                an exception leaves it
            DatabaseError: If the server fails the rollback, e.g. because the
                transaction already expired
        """
        self._check_closed()
        if self._in_transaction_block:
            raise ProgrammingError(
                "Cannot call rollback() inside a transaction() block; raise an exception to roll the block back"
            )
        self._rollback()

    def _rollback(self):
        self._check_closed()
        with self._statement_lock:  # wait for a statement still running on another thread
            txn = self._take_transaction()
            if txn is not None:
                token = self._take_session_token()
                self._set_session_token(self._client.rollback_transaction(_required(token)))

    @contextlib.contextmanager
    def transaction(self) -> Iterator["Connection"]:
        """Run a block in one transaction: commit when it ends, roll back if it raises.

        Turns autocommit off for the block and restores it afterwards. Inside the
        block, autocommit cannot be changed and commit()/rollback() raise, so the
        block stays one transaction. An error from the rollback is dropped so the
        block's own exception propagates.

        Example:
            with conn.transaction():
                cur.execute("SELECT count(*) FROM orders")
                cur.execute("SELECT sum(total) FROM orders")

        Raises:
            ProgrammingError: If a transaction is already open, or the block is
                nested in another transaction() block; inside the block, from
                commit(), rollback() or changing autocommit
        """
        self._check_closed()
        with self._txn_lock:
            if self._in_transaction_block:
                raise ProgrammingError("transaction() blocks cannot be nested")
            if self._txn is not None:
                raise ProgrammingError("A transaction is already open; call commit() or rollback() first")
            previous = self._autocommit
            self._autocommit = False
            self._in_transaction_block = True
        try:
            yield self
        except BaseException:
            try:
                self._rollback()
            except Error:
                pass
            raise
        else:
            self._commit()
        finally:
            with self._txn_lock:
                self._in_transaction_block = False
                if not self._closed and self._txn is None:
                    self._autocommit = previous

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
