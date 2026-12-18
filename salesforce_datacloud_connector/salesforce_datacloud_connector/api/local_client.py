"""Client for a local /v3/query endpoint reached directly: no login, no gateway in between."""

import re
import warnings
from urllib.parse import urlsplit
from typing import Any, Callable, Dict, List, Mapping, Optional, Union

from ..exceptions import InterfaceError, OperationalError
from .client import SESSION_ROUTING_HEADER, DataCloudQueryClient
from .models import QueryStatus

_HEADER_NAME = re.compile(r"^[!#$%&'*+.^_`|~0-9A-Za-z-]+$")
# Owned by the connector because they carry the wire protocol, so callers cannot replace them.
# The routing header too: a transactional request must carry exactly one.
_PROTECTED_HEADERS = frozenset({"accept", "content-type", SESSION_ROUTING_HEADER})

HeaderProvider = Callable[[], Mapping[str, str]]


def _check_headers(source: str, headers: Mapping[str, str]) -> Dict[str, str]:
    """Return a validated copy: ASCII names/values with no control characters, no protocol headers."""
    checked: Dict[str, str] = {}
    for name, value in headers.items():
        if not isinstance(name, str) or not _HEADER_NAME.match(name):
            raise ValueError(f"{source}: invalid header name {name!r}")
        if name.lower() in _PROTECTED_HEADERS:
            raise ValueError(f"{source}: {name} is set by the connector and cannot be overridden")
        if not isinstance(value, str):
            raise ValueError(f"{source}: value of {name} must be a string, got {type(value).__name__}")
        if not value.isascii() or any(ord(c) < 32 or ord(c) == 127 for c in value):
            raise ValueError(f"{source}: value of {name} must contain only printable ASCII characters")
        checked[name] = value
    return checked


_LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})


def _merge_headers(base: Dict[str, str], extra: Mapping[str, str]) -> None:
    """Apply extra over base, replacing a same-named header whatever its casing."""
    for name, value in extra.items():
        for existing in [key for key in base if key.lower() == name.lower()]:
            del base[existing]
        base[name] = value


class LocalClient(DataCloudQueryClient):
    """
    Talks to /v3/query on a local endpoint (e.g. http://127.0.0.1:7483).

    The server trusts request context headers (ctx-tenant-id, ctx-user-id, the governance
    and tracing headers, ...) instead of a bearer token. The client does not know which
    headers a deployment needs; ``headers`` supplies them, either as

    * a mapping, sent with every request and validated when the client is created, or
    * a callable returning a mapping, invoked for every request, so values that change
      per query (the acting user, trace ids) can come from request-scoped state such as
      a ``contextvars.ContextVar``.

    They override the connector's defaults, except ``Accept``, ``Content-Type`` and the
    ``x-hyperdb-query-id`` routing header.
    These headers assert identity and the server trusts them, so use this client only
    with an endpoint you control; a warning is issued for a non-loopback ``http://`` URL.

    The client accepts DML/DDL and implements TransactionalQueryClient with Hyper's
    session-token contract, all over ``POST /v3/query``:

    * every request in a transaction sets the query setting ``v3_session_support=true``;
    * ``BEGIN`` opens a transaction, and its final status carries ``sessionToken``;
    * later statements send that token as ``sessionToken`` in the body and as the
      ``x-hyperdb-query-id`` routing header of that request only;
    * each successful final status carries the token for the next statement, and none
      once the block has ended (``COMMIT`` or ``ROLLBACK``).

    The HTTP field name and the routing header value are assumed until Hyper's HTTP API
    defines them; the server needs its transaction support enabled.
    """

    # The client lets DML/DDL through; Connection manages its transactions.
    supports_writes = True

    def __init__(
        self,
        endpoint: str,
        databases: Optional[List[Dict[str, str]]] = None,
        *,
        headers: Union[Mapping[str, str], HeaderProvider, None] = None,
        **kwargs: Any,
    ):
        if not endpoint.strip().startswith(("http://", "https://")):
            raise ValueError("endpoint needs an explicit scheme, e.g. http://localhost:8080")
        parts = urlsplit(endpoint.strip())
        if parts.scheme == "http" and (parts.hostname or "") not in _LOOPBACK_HOSTS:
            warnings.warn(
                f"LocalClient sends trusted identity headers over plain http to {parts.hostname}",
                UserWarning,
                stacklevel=3,
            )
        super().__init__(tenant_endpoint=endpoint.strip(), auth_token_getter=lambda: "local", **kwargs)
        self._base_url = f"{self.tenant_endpoint}/v3/query"
        self._header_provider: Optional[HeaderProvider] = None
        self._context_headers: Dict[str, str] = {}
        if callable(headers):
            self._header_provider = headers
        elif headers is not None:
            self._context_headers = _check_headers("headers", headers)
        self._databases = [dict(d) for d in databases] if databases else []

    def _get_headers(self, accept: str = "application/json") -> Dict[str, str]:
        headers = super()._get_headers(accept)
        _merge_headers(headers, self._context_headers)
        if self._header_provider is not None:
            try:
                provided = self._header_provider()
            except Exception as error:
                # Only the type is reported: the message may contain the values being propagated.
                raise InterfaceError(f"headers callable failed: {type(error).__name__}") from error
            _merge_headers(headers, _check_headers("headers callable", provided))
        return headers

    def _extra_body(self) -> Dict[str, Any]:
        return {"databases": self._databases} if self._databases else {}

    def begin_transaction(self) -> str:
        """Run BEGIN with session support on and return the session token it opens."""
        status = self._run_transaction_control("BEGIN", session_support=True)
        if status.session_token is None:
            raise OperationalError(
                "BEGIN returned no session token; the server may not have transaction support enabled"
            )
        return status.session_token

    def commit_transaction(self, session_token: str) -> None:
        """Run COMMIT in the transaction.

        Not retried: a second COMMIT could not tell whether the first one landed.
        When no response arrives, it has no status, or the status poll gives
        up, the outcome is unknown. That is raised as OperationalError with SQLSTATE 08007
        (transaction resolution unknown) so it can be told apart from a commit
        the server refused.
        """
        try:
            self._run_transaction_control("COMMIT", session_token=session_token)
        except OperationalError as error:
            if error.http_status is None:
                raise OperationalError(
                    "Commit outcome unknown: the commit's final status was not received", sqlstate="08007"
                ) from error
            raise

    def rollback_transaction(self, session_token: str) -> None:
        """Run ROLLBACK in the transaction."""
        self._run_transaction_control("ROLLBACK", session_token=session_token)

    def _run_transaction_control(
        self, sql: str, *, session_token: Optional[str] = None, session_support: bool = False
    ) -> QueryStatus:
        """Run BEGIN/COMMIT/ROLLBACK and wait for it to complete, returning the final status.

        Sent through /v3/query like any statement (the driver's own control SQL
        bypasses the guard that rejects it from callers). Waiting for completion
        means nothing else is sent on the transaction until the command is done.
        """
        response = self._execute_query(sql, None, None, session_token=session_token, session_support=session_support)
        status = response.status
        if not status.is_complete():
            status = self.poll_until_complete(status.query_id)
        return status
