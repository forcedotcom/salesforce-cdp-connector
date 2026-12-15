"""
DB-API 2.0 Connection implementation for Salesforce Data Cloud.

The Connection class manages the database connection and creates cursors.
"""

import weakref
from typing import Dict, List, Optional

from ._arrow import ArrowBatchReader
from .api.client import DataCloudQueryClient
from .api.protocol import ArrowQueryClient, QueryClient
from .cursor import Cursor, check_sql_operation
from .exceptions import InterfaceError, NotSupportedError, ProgrammingError
from .http_options import HttpOptions
from .metadata import DataCloudTable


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
            client: A ready-made QueryClient (e.g. QueryServiceClient). When given,
                token_provider and http are not used.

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
        cursor = Cursor(self._client)
        self._cursors.add(cursor)
        return cursor

    def execute_arrow_query(self, operation: str, parameters=None, *, settings=None) -> ArrowBatchReader:
        """Execute read-only SQL and return a context-managed iterator of Arrow batches.

        Buffers retain Arrow types and are never converted to Python rows.
        Named parameters and query settings behave as with Cursor.execute().
        The call waits for query completion; iteration fetches any remaining
        pages. Draining the reader receives all rows into the client.
        """
        self._check_closed()
        check_sql_operation(operation)
        if not isinstance(self._client, ArrowQueryClient):
            raise NotSupportedError("This query client does not support Arrow batch retrieval")
        response = self._client.execute_arrow_query(operation, parameters, settings=settings)
        reader = ArrowBatchReader(self._client, response)
        self._arrow_readers.add(reader)
        return reader

    def close(self):
        """
        Close the connection.

        The connection is unusable after this call. All cursors created from it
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
        http = getattr(self._client, "_http", None)
        if http is not None and http.owns_session:
            http.session.close()

    def commit(self):
        """
        Commit any pending transaction.

        Note: V1 driver is read-only, so this is a no-op.
        Provided for DB-API 2.0 compliance.

        Raises:
            InterfaceError: If connection is closed
        """
        self._check_closed()
        # No-op for read-only driver

    def rollback(self):
        """
        Rollback any pending transaction.

        Note: V1 driver is read-only, so this is a no-op.
        Provided for DB-API 2.0 compliance.

        Raises:
            InterfaceError: If connection is closed
        """
        self._check_closed()
        # No-op for read-only driver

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
