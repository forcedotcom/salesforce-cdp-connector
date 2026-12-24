"""
HTTP client for Salesforce Data Cloud off-core Query v3 REST API.

This module implements the v3 REST transport layer for the Query API:
- execute_query: POST /api/v3/query
- get_query_status: GET /api/v3/query/{id}
- fetch_results: GET /api/v3/query/{id}/rows
- cancel_query: DELETE /api/v3/query/{id}
- poll_until_complete: blocking poll until a query completes
- begin_transaction / commit_transaction / rollback_transaction: BEGIN, COMMIT
  and ROLLBACK through POST /api/v3/query, for Connection's transactions

Output format: execute_query and fetch_results request the Arrow IPC stream
via the Accept header. get_query_status has no Arrow variant per the v3 spec
and always requests JSON.
"""

import json
import re
import time
from typing import Any, Callable, Dict, List, Mapping, Optional, Tuple

import requests

from ..exceptions import (
    Error,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    map_http_error_to_exception,
)
from ..http_options import HttpOptions
from .models import _SESSION_TOKEN, QueryResponse, QueryStatus
from .param_encoding import encode_parameter
from .sql_params import pick_name, rewrite_named_parameters

_JSON_MEDIA_TYPE = "application/json"
_ARROW_MEDIA_TYPE = "application/vnd.apache.arrow.stream"
# Transactions: the query setting that opts a request in, and the request header
# that carries the session token (query service routes the request by it).
SESSION_SUPPORT_SETTING = "v3_session_support"
SESSION_TOKEN_HEADER = "x-hyperdb-session-token"


# SQLSTATE for failures the server did not describe (the JDBC driver uses the same code).
_GENERIC_SQLSTATE = "HY000"

# Longest slice of a malformed response body quoted in an error message.
_BODY_EXCERPT_CHARS = 200


def _body_excerpt(response: requests.Response) -> str:
    """Short text excerpt of a response body for an error message: tags stripped, whitespace collapsed."""
    content = response.content or b""
    if not content:
        return "<empty body>"
    try:
        text = content.decode("utf-8")
    except UnicodeDecodeError:
        return f"<binary body, {len(content)} bytes>"
    if "\x00" in text:
        return f"<binary body, {len(content)} bytes>"
    text = " ".join(re.sub(r"<[^>]*>", " ", text).split())
    if not text:
        return "<no text in body>"
    return text if len(text) <= _BODY_EXCERPT_CHARS else text[:_BODY_EXCERPT_CHARS] + "..."


def _malformed_response(response: requests.Response, what: str, include_body: bool = True) -> OperationalError:
    """Build the error for a successful (2xx) response that cannot be decoded; no headers or tokens are quoted."""
    message = f"{what} (HTTP {response.status_code})"
    if include_body:
        message += f": {_body_excerpt(response)}"
    return OperationalError(message, response.status_code)


def _commit_outcome_unknown(reason: str) -> OperationalError:
    return OperationalError(f"Commit outcome unknown: {reason}", sqlstate="08007")


def _session_support_unsupported(error: ProgrammingError) -> NotSupportedError:
    """Turn the server's rejection of the session setting into NotSupportedError, keeping its details."""
    unsupported = NotSupportedError(
        f"The server does not support sessions: it rejected the query setting {SESSION_SUPPORT_SETTING}, "
        "which transactions (autocommit off) and the session opt-in need. The statement was not retried.\n"
        f"{error.message}",
        http_status=error.http_status,
        sqlstate=error.sqlstate,
        details=error.details,
        trace_id=error.trace_id,
        session_token=error.session_token,
    )
    unsupported._reported_in_status = getattr(error, "_reported_in_status", False)
    return unsupported


def build_user_agent(caller_user_agent: Optional[str] = None) -> str:
    """
    Build the User-Agent header value.

    Format: "salesforce-cdp-connector/{version}", optionally followed by a
    space and the caller-supplied user_agent (e.g. "my-app/1.0"), matching
    the JDBC driver's "salesforce-datacloud-jdbc/{version}" convention. The
    product token is the literal driver name (stable across the PyPI
    rename), not the package name.
    """
    # Local import avoids a circular import: the package __init__ imports
    # this module (via connection.py) while defining __version__.
    from .. import __version__

    user_agent = f"salesforce-cdp-connector/{__version__}"
    if caller_user_agent and caller_user_agent.strip():
        user_agent = f"{user_agent} {caller_user_agent.strip()}"
    return user_agent


class DataCloudQueryClient:
    """
    Client for interacting with Salesforce Data Cloud Query API.

    Handles query execution, status polling, result fetching, and cancellation.
    Includes automatic retry logic for transient failures of idempotent calls.
    The query-creating POST is never retried: each attempt would start a new
    query on the server.

    Transactions follow the query service's session-token contract, all over
    ``POST /api/v3/query``:

    * ``BEGIN`` and every request that carries a session token set the query
      setting ``v3_session_support=true``;
    * a ``BEGIN`` sent without a token starts a new session, and its final status
      carries ``sessionToken``;
    * later statements, ``COMMIT`` and ``ROLLBACK`` included, send the latest token
      in the ``x-hyperdb-session-token`` header of that request only. The token is
      never put in the request body, which the server rejects;
    * each successful final status carries the token for the next request, or
      none when no session state remains. If the server keeps the session after
      the transaction, the token a ``COMMIT`` or ``ROLLBACK`` returns is sent
      with the next statement, autocommit or not, to keep using the session;
    * a request whose session is gone (for example expired) fails with SQLSTATE
      ``08003``.

    The server needs its transaction support enabled. A server without session
    support rejects the setting with SQLSTATE ``42601``; that raises
    NotSupportedError and the statement is not sent again. Connection drives this
    through begin_transaction(), execute_query(..., session_token=...),
    commit_transaction() and rollback_transaction().
    """

    # Retry configuration
    MAX_RETRIES = 3
    RETRY_WAIT_SECONDS = 5
    MAX_RETRY_AFTER_SECONDS = 30

    # Long polling configuration (max wait time for status checks)
    MAX_WAIT_TIME_MS = 10000  # 10 seconds

    def __init__(
        self,
        tenant_endpoint: str,
        auth_token_getter: callable,
        dataspace: Optional[str] = None,
        workload: Optional[str] = None,
        user_agent: Optional[str] = None,
        query_settings: Optional[Dict[str, str]] = None,
        on_unauthorized: Optional[Callable[[], None]] = None,
        http: Optional[HttpOptions] = None,
    ):
        """
        Initialize the API client for off-core Query v3.

        Args:
            tenant_endpoint: Data Cloud tenant endpoint (e.g., https://{tenant}.c360a.salesforce.com)
            auth_token_getter: Callable that returns a valid CDP token
            dataspace: Data space name (default: "default")
            workload: Optional workload name for observability
            user_agent: Optional caller identifier appended to the driver's own
                User-Agent token (e.g. "my-app/1.0")
            query_settings: Connection-wide default query settings (e.g. {"time_zone": "UTC"}),
                merged into every execute_query() call's "settings" field. See
                https://tableau.github.io/hyper-db/docs/hyper-api/connection#connection-settings
            on_unauthorized: Optional callback invoked when the API answers 401,
                before the request is retried once with a fresh token from
                auth_token_getter (typically the token provider's
                invalidate_token). Without it, a 401 is raised immediately.
            http: Transport options (session, timeout, TLS verification, proxies)
        """
        self.tenant_endpoint = tenant_endpoint.rstrip("/")
        self.auth_token_getter = auth_token_getter
        self._on_unauthorized = on_unauthorized
        self._http = http or HttpOptions()
        self.dataspace = dataspace or "default"
        self.workload = workload
        self.user_agent = user_agent
        self.default_settings: Dict[str, str] = dict(query_settings) if query_settings else {}
        self._base_url = f"{self.tenant_endpoint}/api/v3/query"

    def _build_user_agent(self) -> str:
        return build_user_agent(self.user_agent)

    def _get_headers(self, accept: str = _JSON_MEDIA_TYPE) -> Dict[str, str]:
        """Get headers for v3 API requests.

        Args:
            accept: Value for the Accept header. Only execute_query and
                fetch_results override this to negotiate Arrow; every other
                endpoint defaults to JSON.
        """
        token = self.auth_token_getter()
        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": accept,
            "User-Agent": self._build_user_agent(),
            "ctx-dataspace-ds_name": self.dataspace,
        }

        # Add workload header if specified
        if self.workload:
            headers["x-hyperdb-workload"] = f"python-connector-v2_{self.workload}"
        else:
            headers["x-hyperdb-workload"] = "python-connector-v2"

        return headers

    def _make_request(
        self,
        method: str,
        url: str,
        params: Optional[Dict[str, Any]] = None,
        json_data: Optional[Dict[str, Any]] = None,
        retry_count: int = 0,
        accept: Optional[str] = None,
        auth_refreshed: bool = False,
        extra_headers: Optional[Dict[str, str]] = None,
    ) -> requests.Response:
        """
        Make an HTTP request with retry logic.

        Network errors, 5xx and 429 responses are retried up to MAX_RETRIES
        times, except for POST: the only POST is the query submission, which
        creates a query on the server, so retrying it would run the SQL again
        (and the earlier attempts could not be cancelled). A 401 is the
        exception, since the request was rejected before it ran.

        Args:
            method: HTTP method (GET, POST, DELETE)
            url: Request URL
            params: Query parameters
            json_data: JSON request body
            retry_count: Current retry attempt
            accept: Accept header value. Defaults to JSON when omitted; pass
                the client's Arrow media type explicitly for the data-bearing
                endpoints (execute_query, fetch_results).
            extra_headers: Headers for this request only, applied over the
                client's headers (e.g. the transaction session-token header).

        Returns:
            Response object

        Raises:
            Exception: If request fails after all retries
        """
        try:
            headers = self._get_headers(accept=accept or _JSON_MEDIA_TYPE)
            if extra_headers:
                headers.update(extra_headers)
            response = self._http.session.request(
                method=method,
                url=url,
                headers=headers,
                params=params,
                json=json_data,
                timeout=self._http.timeout,
            )
            # Check for errors
            if not response.ok:
                # An expired/revoked token: drop the cached one and retry once
                # with a freshly exchanged token.
                if response.status_code == 401 and self._on_unauthorized is not None and not auth_refreshed:
                    self._on_unauthorized()
                    return self._make_request(
                        method,
                        url,
                        params,
                        json_data,
                        retry_count,
                        accept,
                        auth_refreshed=True,
                        extra_headers=extra_headers,
                    )

                # Don't retry client errors (4xx except 429)
                if 400 <= response.status_code < 500 and response.status_code != 429:
                    self._raise_api_error(response, method)

                # Retry on 5xx and 429 (rate limiting), but never the query POST
                if method != "POST" and retry_count < self.MAX_RETRIES:
                    time.sleep(self._retry_wait(response))

                    return self._make_request(
                        method,
                        url,
                        params,
                        json_data,
                        retry_count + 1,
                        accept,
                        auth_refreshed,
                        extra_headers,
                    )

                # All retries exhausted
                self._raise_api_error(response, method)

            return response

        except requests.exceptions.RequestException as e:
            # Network errors - retry if possible (never the query POST)
            if method != "POST" and retry_count < self.MAX_RETRIES:
                time.sleep(self.RETRY_WAIT_SECONDS)
                return self._make_request(
                    method,
                    url,
                    params,
                    json_data,
                    retry_count + 1,
                    accept,
                    auth_refreshed,
                    extra_headers,
                )
            raise OperationalError(f"Request failed: {e}") from e

    def _retry_wait(self, response) -> float:
        """Seconds to wait before retrying: Retry-After capped at the max, else the default."""
        try:
            wait = float(response.headers.get("Retry-After", self.RETRY_WAIT_SECONDS))
        except ValueError:
            return self.RETRY_WAIT_SECONDS
        return min(wait, self.MAX_RETRY_AFTER_SECONDS) if wait >= 0 else self.RETRY_WAIT_SECONDS

    @staticmethod
    def _trace_id(response: requests.Response) -> Optional[str]:
        """
        Return the server trace id from the response headers, or None.
        """
        for name in ("X-B3-TraceId", "x-trace-id"):
            value = (response.headers.get(name) or "").strip()
            if value:
                return value
        return None

    def _raise_api_error(self, response: requests.Response, method: str):
        """
        Raise appropriate exception for API error response.

        The server reports a failure in the x-hyperdb-status header (JSON with
        error.error = SQLSTATE, error.message and error.details); the body is
        often empty and is not read. The message follows the JDBC driver:

            Failed to execute query: <server message>
            SQLSTATE: <sqlstate>
            QUERY-ID: <query id>        (only when the server sent one)
            TRACE-ID: <trace id>        (only when the response carried one)

        The TRACE-ID line comes last and is left out if the message already
        contains the trace id (for example the server text has [TraceId:<id>]).
        The id is also set on the exception's trace_id attribute.

        The "Failed to execute query" prefix is only for the query POST; the
        status, row fetch and cancel calls use "Query request failed".

        A response without a usable header gets the generic SQLSTATE HY000 and
        the HTTP status line as its message; the HTTP status still selects the
        exception class.

        A session token in the header is set on the exception's session_token
        attribute: the session goes on with it even though the statement
        failed. A malformed one is left out, so the current token is kept.
        """
        header_error = self._error_from_status_header(response)
        if header_error:
            sqlstate = header_error.get("error")
            if not isinstance(sqlstate, str) or not sqlstate:
                sqlstate = _GENERIC_SQLSTATE
            message_text = header_error.get("message")
            reason = (
                message_text
                if isinstance(message_text, str) and message_text
                else f"HTTP {response.status_code} {response.reason}"
            )
            details = header_error.get("details")
            details = details if isinstance(details, dict) and details else None
        else:
            sqlstate, details = _GENERIC_SQLSTATE, None
            reason = f"HTTP {response.status_code} {response.reason}"

        action = "Failed to execute query" if method == "POST" else "Query request failed"
        message = f"{action}: {reason}\nSQLSTATE: {sqlstate}"
        query_id = self._query_id_from_status_header(response)
        if query_id:
            message += f"\nQUERY-ID: {query_id}"

        trace_id = self._trace_id(response)
        if trace_id and trace_id not in message:
            message += f"\nTRACE-ID: {trace_id}"

        error = map_http_error_to_exception(
            response.status_code,
            message,
            sqlstate=sqlstate,
            details=details,
            trace_id=trace_id,
            session_token=self._session_token_from_status_header(response),
        )
        # commit_transaction() tells a commit the server refused from a response
        # that carries no query status, such as a gateway's 502/503/504.
        error._reported_in_status = header_error is not None
        raise error

    @staticmethod
    def _status_header(response: requests.Response) -> Optional[Dict[str, Any]]:
        """Return the parsed x-hyperdb-status header, or None if absent or not a JSON object."""
        header = response.headers.get("x-hyperdb-status")
        if not header:
            return None
        try:
            parsed = json.loads(header)
        except ValueError:
            return None
        return parsed if isinstance(parsed, dict) else None

    @classmethod
    def _error_from_status_header(cls, response: requests.Response) -> Optional[Dict[str, Any]]:
        """Return the "error" object of the x-hyperdb-status header, or None if absent or malformed."""
        status = cls._status_header(response)
        error = status.get("error") if status else None
        return error if isinstance(error, dict) else None

    @classmethod
    def _session_token_from_status_header(cls, response: requests.Response) -> Optional[str]:
        """Return the sessionToken of the x-hyperdb-status header, or None if absent or not header-safe."""
        status = cls._status_header(response)
        token = status.get("sessionToken") if status else None
        return token if isinstance(token, str) and _SESSION_TOKEN.fullmatch(token) else None

    @classmethod
    def _query_id_from_status_header(cls, response: requests.Response) -> Optional[str]:
        status = cls._status_header(response)
        query_id = status.get("queryId") if status else None
        return query_id if isinstance(query_id, str) and query_id else None

    @staticmethod
    def _arrow_from_response(response: requests.Response) -> QueryResponse:
        """Parse an Arrow body; anything that is not a valid stream (HTML, truncated bytes, ...) is an OperationalError."""
        try:
            return QueryResponse.from_arrow_bytes(response.content)
        except Error:
            raise
        except Exception as e:
            raise _malformed_response(response, "Query response is not a valid Arrow stream") from e

    @staticmethod
    def _status_from_dict(data: Any, response: requests.Response) -> QueryStatus:
        """Build a QueryStatus from decoded JSON, raising OperationalError if it is not a usable status object."""
        if not isinstance(data, dict):
            raise _malformed_response(response, "Query status is not a JSON object", include_body=False)
        try:
            return QueryStatus.from_dict(data)
        except (AttributeError, TypeError, ValueError) as e:
            raise _malformed_response(response, "Query status has unexpected field types", include_body=False) from e

    @staticmethod
    def _param_entry(value: Any) -> Dict[str, Any]:
        """Build one v3 parameter entry (JSON-string value + server type name)."""
        return encode_parameter(value)

    def _bind_parameters(self, sql: str, params: Optional[Dict[str, Any]]) -> Tuple[str, List[Dict[str, Any]]]:
        """
        Prepare SQL and parameters for v3, which accepts only positional
        (question-mark) parameters.

        The driver advertises paramstyle="named", so callers write :name
        placeholders with a values dict. v3 rejects named placeholders
        ("conflicting parameter style 'named' ... set to 'qmark'"), so each
        :name is rewritten to ? and its value emitted positionally in the order
        the placeholders appear in the SQL. A name used N times expands to N
        question marks and N repeated values.

        SQL that already uses ? placeholders (e.g. internal catalog queries)
        contains no :name tokens: it is passed through unchanged and the value
        array is built from the dict's insertion order.

        Args:
            sql: Query text with :name and/or ? placeholders
            params: Values dict (names match the :name placeholders)

        Returns:
            (sql_with_qmarks, positional_parameter_array)

        Raises:
            ProgrammingError: If the SQL references a :name absent from params
                (including when params is empty), or mixes :name and ? placeholders
        """
        if not params and ":" not in sql:
            return sql, []
        params = params or {}

        def _resolve(name: str, shorter: List[str]) -> str:
            return pick_name(name, shorter, params)

        new_sql, names, has_qmark = rewrite_named_parameters(sql, _resolve)

        if names and has_qmark:
            raise ProgrammingError(
                "Cannot mix named (:name) and positional (?) placeholders in one query; use one style"
            )

        # No :name placeholders but a ? placeholder → qmark-style SQL: positional
        # array from dict order.
        if not names and has_qmark:
            return sql, [self._param_entry(v) for v in params.values()]

        # Neither: the SQL takes no parameters (a name that only appears inside a
        # string or comment is not one), so the unused values are ignored, as
        # with other drivers' named paramstyle.
        if not names:
            return sql, []

        sql_params: List[Dict[str, Any]] = []
        for name in names:
            if name not in params:
                hint = " (write ':a - 1' with spaces for subtraction)" if "-" in name else ""
                raise ProgrammingError(f"No value supplied for named parameter ':{name}'{hint}")
            sql_params.append(self._param_entry(params[name]))
        return new_sql, sql_params

    @staticmethod
    def _check_settings(settings: Optional[Dict[str, Optional[str]]]) -> Dict[str, Optional[str]]:
        """Return settings ({} for None), raising ProgrammingError unless it is a mapping with string names."""
        if settings is None:
            return {}
        if not isinstance(settings, Mapping):
            raise ProgrammingError(f"Query settings must be a mapping, got {type(settings).__name__}")
        for key in settings:
            if not isinstance(key, str):
                raise ProgrammingError(f"Query setting name {key!r} must be a string, got {type(key).__name__}")
        return settings

    def _merge_settings(self, settings: Optional[Dict[str, Optional[str]]]) -> Dict[str, str]:
        """
        Merge connection-level default settings with per-call settings.

        Per-call settings win on key collision, and a per-call value of None drops
        that key for this call. Values must be strings, matching the server's
        Map<String,String> contract (same shape as the JDBC driver's gRPC
        QueryParam.settings). Names are passed through unchanged, as the JDBC driver does.

        Raises:
            ProgrammingError: If settings is not a mapping, a name is not a string,
                or a value is neither a string nor (per call) None
        """
        per_call = self._check_settings(settings)
        merged = {**self.default_settings, **per_call}
        for key, value in merged.items():
            if not isinstance(value, str) and not (value is None and key in per_call):
                raise ProgrammingError(f"Query setting '{key}' must be a string, got {type(value).__name__}")
        return {key: value for key, value in merged.items() if value is not None}

    def execute_query(
        self,
        sql: str,
        parameters: Optional[Dict[str, Any]] = None,
        settings: Optional[Dict[str, str]] = None,
        *,
        session_token: Optional[str] = None,
    ) -> QueryResponse:
        """
        Execute a SQL query via POST /api/v3/query.

        Args:
            sql: SQL query string
            parameters: Named parameters dict (e.g., {"status": "Active"})
            settings: Per-call query settings (e.g. {"time_zone": "UTC"}), merged
                over the connection-level defaults; per-call wins on collision.
                A value of None drops that setting for this call.
            session_token: Run the statement in the session this token
                identifies, sent in the session-token header (see the class
                docstring). The final status carries the token to use next.

        Returns:
            QueryResponse with initial results and status

        Raises:
            ProgrammingError: For SQL syntax errors (400) or an invalid setting
            OperationalError: For auth/network failures (401, 403, 500+)
        """
        return self._execute_query(sql, parameters, settings, session_token=session_token)

    def _execute_query(
        self,
        sql: str,
        parameters: Optional[Dict[str, Any]],
        settings: Optional[Dict[str, str]],
        *,
        session_token: Optional[str] = None,
        session_support: bool = False,
    ) -> QueryResponse:
        response = self._submit_query(sql, parameters, settings, session_token, session_support)
        return self._query_response(response)

    def _submit_query(
        self,
        sql: str,
        parameters: Optional[Dict[str, Any]],
        settings: Optional[Dict[str, str]],
        session_token: Optional[str],
        session_support: bool,
    ) -> requests.Response:
        """POST the statement and return the server's successful response, not yet decoded."""
        # v3 accepts only positional (qmark) parameters; rewrite any :name
        # placeholders and build the positional array in SQL order.
        sql, sql_params = self._bind_parameters(sql, parameters)

        merged_settings = self._merge_settings(settings)
        if session_support or session_token is not None:
            # Opts the request in to transactions; implied by a session token.
            merged_settings[SESSION_SUPPORT_SETTING] = "true"

        request_body = {
            "sql": sql,
            "transferMode": "ADAPTIVE",
        }

        if sql_params:
            request_body["parameters"] = sql_params

        if merged_settings:
            request_body["settings"] = merged_settings

        extra_headers = None
        if session_token is not None:
            # Only this request carries the token, and only in the header; polling,
            # fetch and cancel use the query id.
            extra_headers = {SESSION_TOKEN_HEADER: session_token}

        try:
            return self._make_request(
                "POST", self._base_url, json_data=request_body, accept=_ARROW_MEDIA_TYPE, extra_headers=extra_headers
            )
        except ProgrammingError as error:
            # A server without session support rejects the setting as an unknown
            # parameter (42601). Report that clearly; never strip the setting and
            # resend, which would run the statement outside any session.
            if (
                SESSION_SUPPORT_SETTING in merged_settings
                and error.sqlstate == "42601"
                and SESSION_SUPPORT_SETTING in error.message
            ):
                raise _session_support_unsupported(error) from error
            raise

    def _query_response(self, response: requests.Response) -> QueryResponse:
        """Decode a successful response to the query POST: status header first, then the Arrow body."""
        # Parse status from x-hyperdb-status header (v3) first. The header carries
        # the queryId/rowCount/completionStatus the cursor relies on, and must be
        # read before the body: under the ADAPTIVE transfer mode this client always
        # sends, a query that hasn't produced rows yet still gets a 200 with this
        # header set but a zero-length Arrow body (QueryV3ResponseArrowHttpMessageConverter
        # writes `new byte[0]` when there's no Hyper binary part yet).
        status_header = response.headers.get("x-hyperdb-status")
        if not status_header:
            raise OperationalError("Missing x-hyperdb-status header in query response")

        try:
            status_data = json.loads(status_header)
        except ValueError as e:
            raise _malformed_response(response, "x-hyperdb-status header is not valid JSON", include_body=False) from e
        status = self._status_from_dict(status_data, response)

        # Parse response body. A zero-length Arrow body means Hyper hasn't produced
        # any rows yet (still running) rather than a malformed response -- unlike an
        # empty-but-valid IPC stream (schema message present, zero rows), which
        # from_arrow_bytes handles on its own.
        if not response.content:
            query_response = QueryResponse(data=[], metadata=[], returned_rows=0)
        else:
            try:
                query_response = self._arrow_from_response(response)
            except Error as error:
                if status.is_complete():
                    # The statement completed even though its rows cannot be read:
                    # the cursor still records this status (and its session token).
                    error._completed_status = status
                raise

        query_response.status = status

        return query_response

    def get_query_status(self, query_id: str, wait_time_ms: Optional[int] = None) -> QueryStatus:
        """
        Get query status via GET /api/v3/query/{queryId}.

        Args:
            query_id: Query ID from execute_query
            wait_time_ms: Milliseconds to wait before returning (long-polling, max 10000)

        Returns:
            QueryStatus object (parsed from the JSON response body)

        Raises:
            OperationalError: For network failures
        """
        url = f"{self._base_url}/{query_id}"
        params = {}

        # Use long-polling to reduce API calls
        if wait_time_ms is not None:
            params["waitTimeMs"] = min(wait_time_ms, self.MAX_WAIT_TIME_MS)

        response = self._make_request("GET", url, params=params)

        # Unlike execute_query's POST, this endpoint never sets x-hyperdb-status
        # (QueryV3Controller.getQueryStatusV3 returns the status as the JSON
        # body directly); parse the body instead of looking for the header.
        try:
            body = response.json()
        except ValueError as e:
            raise _malformed_response(response, "Query status response is not valid JSON") from e
        return self._status_from_dict(body, response)

    def fetch_results(
        self,
        query_id: str,
        offset: int = 0,
        row_limit: int = 1000000,
        omit_schema: bool = True,
    ) -> QueryResponse:
        """
        Fetch query results via GET /api/v3/query/{queryId}/rows.

        Args:
            query_id: Query ID
            offset: Starting row number (0-based, required in v3)
            row_limit: Maximum rows to return (default: 1000000, server may limit)
            omit_schema: If True, omit metadata in response (not used in v3, kept for compatibility)

        Returns:
            QueryResponse with rows

        Raises:
            ProgrammingError: If offset is out of range (400)
            OperationalError: For network failures
        """
        url = f"{self._base_url}/{query_id}/rows"
        params = {
            "offset": offset,
            "limit": row_limit,
            "byteLimit": 20971520,  # 20MB default
        }

        try:
            response = self._make_request("GET", url, params=params, accept=_ARROW_MEDIA_TYPE)
            # Same zero-length-body case as execute_query: under ADAPTIVE
            # transfer mode, a chunk that hasn't produced any Arrow binary
            # part yet still comes back 200 with an empty body rather than
            # a parseable (even if empty) IPC stream.
            if not response.content:
                return QueryResponse(data=[], metadata=[], returned_rows=0)
            return self._arrow_from_response(response)
        except OperationalError:
            raise
        except Exception as e:
            # Handle "Request out of range" gracefully (400 error)
            if "out of range" in str(e).lower():
                # Return empty response
                return QueryResponse(data=[], metadata=[], returned_rows=0)
            raise

    def cancel_query(self, query_id: str):
        """
        Cancel a running query via DELETE /api/v3/query/{queryId}.

        Args:
            query_id: Query ID to cancel

        Raises:
            OperationalError: For network failures
        """
        url = f"{self._base_url}/{query_id}"
        self._make_request("DELETE", url)

    def poll_until_complete(
        self, query_id: str, poll_interval_ms: int = 5000, timeout_seconds: int = 300
    ) -> QueryStatus:
        """
        Poll query status until it completes or times out.

        Uses long-polling with waitTimeMs to reduce API calls.

        Args:
            query_id: Query ID to poll
            poll_interval_ms: Milliseconds to wait between polls (used as waitTimeMs)
            timeout_seconds: Maximum time to wait (default: 5 minutes)

        Returns:
            Final QueryStatus

        Raises:
            OperationalError: If query times out or fails
        """
        start_time = time.time()
        wait_time_ms = min(poll_interval_ms, self.MAX_WAIT_TIME_MS)

        while True:
            status = self.get_query_status(query_id, wait_time_ms=wait_time_ms)

            if status.is_complete():
                return status

            # Check timeout
            elapsed = time.time() - start_time
            if elapsed > timeout_seconds:
                raise OperationalError(f"Query timed out after {timeout_seconds} seconds")

            # Long-polling with waitTimeMs means we don't need additional sleep
            # The server will wait up to waitTimeMs before responding

    def begin_transaction(self, session_token: Optional[str] = None) -> str:
        """Run BEGIN with session support on and return the session token of its transaction.

        Args:
            session_token: Begin in the session this token identifies (the token
                the previous COMMIT or ROLLBACK returned). None starts a new session.

        Raises:
            OperationalError: If the final status has no session token, e.g.
                because the server does not have transaction support enabled
        """
        status = self._run_transaction_control("BEGIN", session_token=session_token, session_support=True)
        if status.session_token is None:
            raise OperationalError(
                "BEGIN returned no session token; the server may not have transaction support enabled"
            )
        return status.session_token

    def commit_transaction(self, session_token: str) -> Optional[str]:
        """Run COMMIT in the transaction; return the session token its final status carries, if any.

        Not retried: a second COMMIT could not tell whether the first one landed.
        An error response whose status header reports the error is the server
        refusing the commit, and is raised as is. Any other failure means the
        outcome is unknown: no response arrived, an error response carried no
        query status (for example a gateway's 502, 503 or 504), the response
        could not be decoded, or the
        status of a COMMIT still running could not be retrieved or decoded
        (including a poll that gives up). That is raised as OperationalError
        with SQLSTATE 08007 (transaction resolution unknown), so it can be told
        apart from a commit the server refused. A failure while polling is
        always unknown, even with an error status from the server, since the
        client cannot tell the commit's own error from a failed status lookup.
        """
        try:
            response = self._submit_query("COMMIT", None, None, session_token, False)
        except Error as error:
            if error.http_status is None:
                if isinstance(error, OperationalError):
                    raise _commit_outcome_unknown("no response to the commit arrived") from error
                raise
            if not getattr(error, "_reported_in_status", False):
                raise _commit_outcome_unknown(
                    f"the response to the commit (HTTP {error.http_status}) carried no query status"
                ) from error
            raise
        try:
            return self._final_status(response).session_token
        except Error as error:
            raise _commit_outcome_unknown("the commit's final status could not be retrieved or decoded") from error

    def rollback_transaction(self, session_token: str) -> Optional[str]:
        """Run ROLLBACK in the transaction; return the session token its final status carries, if any."""
        return self._run_transaction_control("ROLLBACK", session_token=session_token).session_token

    def _run_transaction_control(
        self, sql: str, *, session_token: Optional[str] = None, session_support: bool = False
    ) -> QueryStatus:
        """Run BEGIN/COMMIT/ROLLBACK and wait for it to complete, returning the final status.

        Sent through POST /api/v3/query like any statement (the driver's own
        control SQL bypasses the cursor guard that rejects it from callers).
        Waiting for completion means nothing else is sent on the transaction
        until the command is done.
        """
        return self._final_status(self._submit_query(sql, None, None, session_token, session_support))

    def _final_status(self, response: requests.Response) -> QueryStatus:
        """Decode the response to a transaction-control POST, polling until the command completes."""
        status = self._query_response(response).status
        if not status.is_complete():
            status = self.poll_until_complete(status.query_id)
        return status
