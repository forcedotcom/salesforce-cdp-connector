"""Client for a Query Service reached directly: no login, no gateway in between."""

from typing import Any, Dict, List, Optional

from .client import DataCloudQueryClient


class QueryServiceClient(DataCloudQueryClient):
    """
    Talks to /v3/query on a Query Service endpoint (e.g. http://localhost:8080).

    The server trusts the ctx-* headers instead of a bearer token, so the tenant
    and user are sent as headers. Optional ``databases`` ([{"path", "alias"}]) are
    attached to Hyper for each query.
    """

    def __init__(
        self,
        endpoint: str,
        tenant_id: str,
        user_id: str = "tester",
        databases: Optional[List[Dict[str, str]]] = None,
        **kwargs: Any,
    ):
        if not endpoint.strip().startswith(("http://", "https://")):
            raise ValueError("endpoint needs an explicit scheme, e.g. http://localhost:8080")
        super().__init__(tenant_endpoint=endpoint.strip(), auth_token_getter=lambda: "local", **kwargs)
        self._base_url = f"{self.tenant_endpoint}/v3/query"
        self._tenant_id = tenant_id
        self._user_id = user_id
        self._databases = [dict(d) for d in databases] if databases else []

    def _get_headers(self, accept: str = "application/json") -> Dict[str, str]:
        headers = super()._get_headers(accept)
        headers.update({"ctx-tenant-id": self._tenant_id, "ctx-user-id": self._user_id, "dataspace": self.dataspace})
        return headers

    def _extra_body(self) -> Dict[str, Any]:
        return {"databases": self._databases} if self._databases else {}
