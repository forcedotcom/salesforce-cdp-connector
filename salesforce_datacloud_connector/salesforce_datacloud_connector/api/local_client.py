"""Client for a local /v3/query endpoint reached directly: no login, no gateway in between."""

import re
import warnings
from urllib.parse import urlsplit
from typing import Any, Callable, Dict, List, Mapping, Optional, Union

from ..exceptions import InterfaceError
from .client import DataCloudQueryClient

_HEADER_NAME = re.compile(r"^[!#$%&'*+.^_`|~0-9A-Za-z-]+$")
# Owned by the connector because they carry the wire protocol, so callers cannot replace them.
_PROTECTED_HEADERS = frozenset({"accept", "content-type"})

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

    They override the connector's defaults, except ``Accept`` and ``Content-Type``.
    These headers assert identity and the server trusts them, so use this client only
    with an endpoint you control; a warning is issued for a non-loopback ``http://`` URL.
    """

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
