"""Tests for transactions (autocommit off) over the Data Cloud client's session tokens.

BEGIN/COMMIT/ROLLBACK run as statements on POST /api/v3/query with the query
setting v3_session_support=true. Each final status carries "sessionToken" for
the next request, which sends it in the x-hyperdb-session-token header (never
in the body). The server decides whether the session outlives the
transaction: a token a COMMIT or ROLLBACK returns is sent with the next
statement, autocommit or not, and with the next BEGIN; without one, the next
statement runs without a session. A failed statement keeps the session, with
the token its status carried, else the current one.
"""

import base64
import inspect
import json
import threading
import time
from unittest.mock import Mock

import pyarrow as pa
import pytest
import requests
import responses

import salesforce_datacloud_connector as sfdc
from salesforce_datacloud_connector import connection as connection_module
from salesforce_datacloud_connector.api.client import DataCloudQueryClient
from salesforce_datacloud_connector.api.models import QueryStatus
from salesforce_datacloud_connector.connection import Connection
from salesforce_datacloud_connector.exceptions import (
    DatabaseError,
    DataError,
    InterfaceError,
    InternalError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    map_http_error_to_exception,
)
from tests._arrow_fixtures import build_arrow_ipc_bytes

ENDPOINT = "https://tenant.c360a.salesforce.com"
QUERY_URL = f"{ENDPOINT}/api/v3/query"
TOKEN_HEADER = "x-hyperdb-session-token"


def _cdp_token():
    def b64(data):
        return base64.urlsafe_b64encode(json.dumps(data).encode()).rstrip(b"=").decode()

    return f"{b64({'alg': 'none'})}.{b64({'exp': time.time() + 3600})}.sig"


def _connect(**kwargs):
    return sfdc.connect(auth_type="cdp_token", cdp_token=_cdp_token(), tenant_endpoint=ENDPOINT, **kwargs)


def _status(token=None, **fields):
    status = {"queryId": "q1", "completionStatus": "FINISHED", "progress": 1.0, "rowCount": 0, "chunkCount": 0}
    if token is not None:
        status["sessionToken"] = token
    status.update(fields)
    return status


def _add_ok(token=None, *, rows=False, **fields):
    """Queue a successful, complete response to the next POST /api/v3/query."""
    body = b""
    if rows:
        body = build_arrow_ipc_bytes([pa.field("n", pa.int32(), nullable=False)], [(1,)])
        fields = {"completionStatus": "RESULTS_PRODUCED", "rowCount": 1, "chunkCount": 1, **fields}
    headers = {"x-hyperdb-status": json.dumps(_status(token, **fields))}
    responses.add(responses.POST, QUERY_URL, body=body, headers=headers, status=200)


def _failure_headers(sqlstate, message="failed", token=None):
    status = {"queryId": None, "completionStatus": "ERROR", "chunkCount": 0, "rowCount": 0}
    status["error"] = {"error": sqlstate, "message": message}
    if token is not None:
        status["sessionToken"] = token
    return {"x-hyperdb-status": json.dumps(status)}


def _add_failure(sqlstate, message="failed", http_status=400, token=None):
    """Queue a failed response to the next POST /api/v3/query; token: the sessionToken of its status."""
    headers = _failure_headers(sqlstate, message, token)
    responses.add(responses.POST, QUERY_URL, body="", headers=headers, status=http_status)


def _sent():
    """(sql, session-token header, v3_session_support) for each POST /api/v3/query."""
    sent = []
    for call in responses.calls:
        if call.request.method != "POST":
            continue
        body = json.loads(call.request.body)
        assert "sessionToken" not in body  # the server rejects the token in the body
        sent.append(
            (
                body["sql"],
                call.request.headers.get(TOKEN_HEADER),
                body.get("settings", {}).get("v3_session_support"),
            )
        )
    return sent


def _sql_sent():
    return [sql for sql, _, _ in _sent()]


# --- autocommit on (default) ------------------------------------------------


@responses.activate
def test_default_autocommit_sends_no_session_setting_token_or_header():
    _add_ok()
    _add_ok(rows=True)
    conn = _connect()
    assert conn.autocommit is True

    cur = conn.cursor()
    cur.execute("SELECT 1")
    cur.execute("SELECT n FROM t")
    conn.commit()
    conn.rollback()
    conn.close()

    assert _sent() == [("SELECT 1", None, None), ("SELECT n FROM t", None, None)]


def test_autocommit_is_keyword_only():
    assert inspect.signature(sfdc.connect).parameters["autocommit"].kind is inspect.Parameter.KEYWORD_ONLY
    assert inspect.signature(Connection).parameters["autocommit"].kind is inspect.Parameter.KEYWORD_ONLY


def test_cursor_knows_its_connection():
    conn = _connect()
    assert conn.cursor().connection is conn


# --- begin / statements / commit --------------------------------------------


@responses.activate
def test_statements_run_in_one_transaction_with_the_token_and_commit():
    _add_ok("s1")  # BEGIN
    _add_ok("s1")  # SELECT 1
    _add_ok("s1", rows=True)  # SELECT n
    _add_ok()  # COMMIT ends the block
    conn = _connect(autocommit=False)
    cur = conn.cursor()

    cur.execute("SELECT 1")
    cur.execute("SELECT n FROM t")
    assert cur.fetchall() == [(1,)]
    conn.commit()

    assert _sent() == [
        ("BEGIN", None, "true"),
        ("SELECT 1", "s1", "true"),
        ("SELECT n FROM t", "s1", "true"),
        ("COMMIT", "s1", "true"),
    ]


@responses.activate
def test_after_commit_the_next_statement_begins_a_new_transaction():
    _add_ok("s1")
    _add_ok("s1")
    _add_ok()
    _add_ok("s2")
    _add_ok("s2")
    conn = _connect(autocommit=False)
    cur = conn.cursor()

    cur.execute("SELECT 1")
    conn.commit()
    cur.execute("SELECT 2")

    assert _sql_sent() == ["BEGIN", "SELECT 1", "COMMIT", "BEGIN", "SELECT 2"]
    assert _sent()[-1][1] == "s2"


@responses.activate
def test_each_final_status_replaces_the_token():
    _add_ok("s1")
    _add_ok("s2")
    _add_ok("s3")
    _add_ok()
    conn = _connect(autocommit=False)
    cur = conn.cursor()

    cur.execute("SELECT 1")
    cur.execute("SELECT 2")
    conn.commit()

    assert [token for _, token, _ in _sent()] == [None, "s1", "s2", "s3"]


@responses.activate
def test_a_statement_status_without_a_token_fails_the_transaction():
    # A query service that ignores the session-token header answers without a
    # token, and the statement may have run outside the transaction.
    _add_ok("s1")  # BEGIN
    _add_ok(rows=True)  # no token
    _add_ok()  # ROLLBACK
    conn = _connect(autocommit=False)
    cur = conn.cursor()

    with pytest.raises(OperationalError, match="no session token"):
        cur.execute("SELECT n FROM t")
    assert cur.description is None and cur.rowcount == -1  # the result is not exposed
    with pytest.raises(InternalError) as err:
        cur.execute("SELECT 2")
    assert err.value.sqlstate == "25P02"
    with pytest.raises(OperationalError) as err:
        conn.commit()

    assert err.value.sqlstate == "40000"
    assert _sent() == [
        ("BEGIN", None, "true"),
        ("SELECT n FROM t", "s1", "true"),
        ("ROLLBACK", "s1", "true"),  # with the last token the transaction had
    ]


@responses.activate
def test_commit_and_rollback_without_a_statement_send_nothing():
    conn = _connect(autocommit=False)
    conn.commit()
    conn.rollback()
    assert len(responses.calls) == 0


@responses.activate
def test_begin_sends_the_connection_headers_and_settings():
    _add_ok("s1")
    _add_ok("s1")
    conn = _connect(dataspace="sales", workload="nightly", query_settings={"time_zone": "UTC"}, autocommit=False)

    conn.cursor().execute("SELECT 1")

    begin, statement = (call.request for call in responses.calls)
    assert json.loads(begin.body)["settings"] == {"time_zone": "UTC", "v3_session_support": "true"}
    assert json.loads(statement.body)["settings"] == {"time_zone": "UTC", "v3_session_support": "true"}
    for request in (begin, statement):
        assert request.headers["ctx-dataspace-ds_name"] == "sales"
        assert request.headers["x-hyperdb-workload"] == "python-connector-v2_nightly"
        assert request.headers["Authorization"].startswith("Bearer ")
    assert TOKEN_HEADER not in begin.headers
    assert statement.headers[TOKEN_HEADER] == "s1"


@responses.activate
def test_statement_settings_are_merged_with_the_session_setting():
    _add_ok("s1")
    _add_ok("s1")
    conn = _connect(autocommit=False)

    conn.cursor().execute("SELECT 1", settings={"time_zone": "UTC"})

    assert json.loads(responses.calls[1].request.body)["settings"] == {
        "time_zone": "UTC",
        "v3_session_support": "true",
    }


@responses.activate
def test_an_asynchronous_begin_is_polled_before_the_first_statement():
    _add_ok(queryId="qb", completionStatus="RUNNING", progress=0.0)
    responses.add(responses.GET, f"{QUERY_URL}/qb", json=_status("s1", queryId="qb"), status=200)
    _add_ok("s1")
    conn = _connect(autocommit=False)

    conn.cursor().execute("SELECT 1")

    assert [c.request.method for c in responses.calls] == ["POST", "GET", "POST"]
    assert _sent()[-1][1] == "s1"


@responses.activate
def test_the_token_comes_from_the_polled_final_status_and_polls_carry_no_token():
    _add_ok("s1")  # BEGIN
    _add_ok("s1", queryId="q2", completionStatus="RUNNING", progress=0.0)
    responses.add(responses.GET, f"{QUERY_URL}/q2", json=_status("s2", queryId="q2"), status=200)
    _add_ok("s2")
    conn = _connect(autocommit=False)
    cur = conn.cursor()

    cur.execute("SELECT 1")
    cur.execute("SELECT 2")

    poll = next(c.request for c in responses.calls if c.request.method == "GET")
    assert TOKEN_HEADER not in poll.headers
    assert "sessionToken" not in poll.url
    assert _sent()[-1][1] == "s2"


@responses.activate
def test_an_auth_retry_keeps_the_session_token_header():
    _add_ok("s1")
    _add_failure("28000", "expired token", http_status=401)
    _add_ok("s1")
    conn = _connect(autocommit=False)

    conn.cursor().execute("SELECT 1")

    assert _sent()[1:] == [("SELECT 1", "s1", "true"), ("SELECT 1", "s1", "true")]


@pytest.mark.parametrize("token_field", [{}, {"sessionToken": ""}])
@responses.activate
def test_begin_without_a_token_fails_and_no_transaction_is_kept(token_field):
    _add_ok(**token_field)
    _add_ok("s1")
    _add_ok("s1")
    conn = _connect(autocommit=False)
    cur = conn.cursor()

    with pytest.raises(OperationalError, match="no session token"):
        cur.execute("SELECT 1")
    cur.execute("SELECT 1")  # begins again

    assert _sql_sent() == ["BEGIN", "BEGIN", "SELECT 1"]


@responses.activate
def test_a_malformed_token_is_an_error_and_keeps_the_previous_token():
    _add_ok("s1")
    _add_ok(sessionToken=42)
    _add_ok()  # ROLLBACK
    conn = _connect(autocommit=False)

    with pytest.raises(OperationalError, match="unexpected field types"):
        conn.cursor().execute("SELECT 1")
    conn.rollback()

    assert _sent()[-1] == ("ROLLBACK", "s1", "true")


def test_status_session_token_parsing():
    assert QueryStatus.from_dict(_status("s1")).session_token == "s1"
    assert QueryStatus.from_dict(_status("a.B-c_~=/+!")).session_token == "a.B-c_~=/+!"
    assert QueryStatus.from_dict(_status()).session_token is None
    assert QueryStatus.from_dict(_status(sessionToken="")).session_token is None
    with pytest.raises(TypeError):
        QueryStatus.from_dict(_status(sessionToken=["s1"]))


@pytest.mark.parametrize("token", ["s 1", "s1\r\nx-injected: 1", "s\x7f", "s\u00e9"])
def test_a_token_that_cannot_go_in_a_header_is_rejected(token):
    with pytest.raises(ValueError):
        QueryStatus.from_dict(_status(token))


@responses.activate
def test_a_statement_status_with_a_header_unsafe_token_is_an_error_and_keeps_the_previous_token():
    _add_ok("s1")
    _add_ok("s 2")
    _add_ok()  # ROLLBACK
    conn = _connect(autocommit=False)

    with pytest.raises(OperationalError, match="unexpected field types"):
        conn.cursor().execute("SELECT 1")
    conn.rollback()

    assert _sent()[-1] == ("ROLLBACK", "s1", "true")


# --- session reuse ----------------------------------------------------------


@pytest.mark.parametrize("end", ["commit", "rollback"])
@responses.activate
def test_the_next_begin_reuses_the_session_the_last_transaction_left(end):
    _add_ok("s1")  # BEGIN
    _add_ok("s2")
    _add_ok("s3")  # COMMIT / ROLLBACK: the session outlives the transaction
    _add_ok("s4")  # BEGIN in the same session
    _add_ok("s5")
    conn = _connect(autocommit=False)
    cur = conn.cursor()

    cur.execute("SELECT 1")
    getattr(conn, end)()
    cur.execute("SELECT 2")

    assert _sent() == [
        ("BEGIN", None, "true"),
        ("SELECT 1", "s1", "true"),
        (end.upper(), "s2", "true"),
        ("BEGIN", "s3", "true"),
        ("SELECT 2", "s4", "true"),
    ]


@responses.activate
def test_a_failed_begin_in_the_kept_session_starts_a_new_session():
    _add_ok("s1")
    _add_ok("s1")
    _add_ok("s2")  # COMMIT
    _add_failure("08003", "session expired")  # BEGIN with s2
    _add_ok("t1")  # BEGIN without a token
    _add_ok("t1")
    conn = _connect(autocommit=False)
    cur = conn.cursor()

    cur.execute("SELECT 1")
    conn.commit()
    cur.execute("SELECT 2")

    assert _sent()[3:] == [("BEGIN", "s2", "true"), ("BEGIN", None, "true"), ("SELECT 2", "t1", "true")]


@pytest.mark.parametrize(
    "failure, next_token",
    [
        ("network", "s2"),  # no status: keep sending the session's token
        ("server", "s2"),  # a status without a token: keep the current one
        ("server with token", "s3"),  # a status with a token: use it, even though BEGIN failed
    ],
)
@responses.activate
def test_a_failed_begin_in_the_kept_session_keeps_the_session_unless_it_is_gone(failure, next_token):
    _add_ok("s1")
    _add_ok("s1")
    _add_ok("s2")  # COMMIT
    if failure == "network":
        responses.add(responses.POST, QUERY_URL, body=requests.ConnectionError("connection reset"))
    else:
        _add_failure("XX000", "internal error", http_status=500, token="s3" if failure.endswith("token") else None)
    _add_ok("s4")  # BEGIN, on the next statement
    _add_ok("s4")
    conn = _connect(autocommit=False)
    cur = conn.cursor()
    cur.execute("SELECT 1")
    conn.commit()

    with pytest.raises(DatabaseError):
        cur.execute("SELECT 2")
    cur.execute("SELECT 3")

    assert _sent()[3:] == [("BEGIN", "s2", "true"), ("BEGIN", next_token, "true"), ("SELECT 3", "s4", "true")]


@responses.activate
def test_a_cancelled_begin_keeps_the_session_an_autocommit_statement_started():
    _add_ok("s1")  # SET
    _add_failure("57014", "canceling statement due to user request")  # BEGIN with s1
    _add_ok("s2")  # BEGIN with s1 again, on the next statement
    _add_ok("s2", rows=True)
    conn = _connect(query_settings={"v3_session_support": "true"})
    cur = conn.cursor()
    cur.execute("SET timezone = 'Europe/Berlin'")
    conn.autocommit = False

    with pytest.raises(DatabaseError) as err:
        cur.execute("SHOW timezone")
    assert err.value.sqlstate == "57014"
    cur.execute("SHOW timezone")

    assert _sent() == [
        ("SET timezone = 'Europe/Berlin'", None, "true"),
        ("BEGIN", "s1", "true"),
        ("BEGIN", "s1", "true"),
        ("SHOW timezone", "s2", "true"),
    ]


@responses.activate
def test_a_kept_session_is_tried_once():
    _add_ok("s1")
    _add_ok("s1")
    _add_ok("s2")  # COMMIT
    _add_failure("08003", "session expired")  # BEGIN with s2
    _add_failure("XX000", "internal error", http_status=500)  # BEGIN without a token
    _add_ok("t1")  # the next statement's BEGIN, without a token
    _add_ok("t1")
    conn = _connect(autocommit=False)
    cur = conn.cursor()
    cur.execute("SELECT 1")
    conn.commit()

    with pytest.raises(DatabaseError):
        cur.execute("SELECT 2")
    cur.execute("SELECT 3")

    assert [token for sql, token, _ in _sent() if sql == "BEGIN"] == [None, "s2", None, None]


@responses.activate
def test_after_a_commit_with_an_unknown_outcome_the_next_begin_starts_a_new_session():
    _add_ok("s1")
    _add_ok("s1")
    responses.add(responses.POST, QUERY_URL, body=requests.ConnectionError("connection reset"))  # COMMIT
    _add_ok("t1")
    _add_ok("t1")
    conn = _connect(autocommit=False)
    cur = conn.cursor()
    cur.execute("SELECT 1")
    with pytest.raises(OperationalError):
        conn.commit()

    cur.execute("SELECT 2")

    assert _sent()[-2:] == [("BEGIN", None, "true"), ("SELECT 2", "t1", "true")]


@responses.activate
def test_after_a_failed_rollback_the_next_begin_starts_a_new_session():
    _add_ok("s1")
    _add_ok("s1")
    _add_failure("XX000", "internal error", http_status=500)  # ROLLBACK
    _add_ok("t1")
    _add_ok("t1")
    conn = _connect(autocommit=False)
    cur = conn.cursor()
    cur.execute("SELECT 1")
    with pytest.raises(DatabaseError):
        conn.rollback()

    cur.execute("SELECT 2")

    assert _sent()[-2:] == [("BEGIN", None, "true"), ("SELECT 2", "t1", "true")]


@responses.activate
def test_the_rollback_after_a_failed_statement_keeps_the_session_for_the_next_begin():
    _add_ok("s1")
    _add_failure("22012", "division by zero")
    _add_ok("s2")  # ROLLBACK, from commit()
    _add_ok("s3")  # BEGIN with s2
    _add_ok("s3")
    conn = _connect(autocommit=False)
    cur = conn.cursor()
    with pytest.raises(DataError):
        cur.execute("SELECT 1/0")
    with pytest.raises(OperationalError):
        conn.commit()

    cur.execute("SELECT 2")

    assert _sent()[2:] == [("ROLLBACK", "s1", "true"), ("BEGIN", "s2", "true"), ("SELECT 2", "s3", "true")]


@responses.activate
def test_autocommit_statements_run_in_the_session_until_a_status_has_no_token():
    _add_ok("s1")
    _add_ok("s1")
    _add_ok("s2")  # COMMIT
    _add_ok("s3")
    _add_ok()  # no token: no session state remains
    _add_ok()
    conn = _connect(autocommit=False)
    conn.cursor().execute("SELECT 1")
    conn.commit()

    conn.autocommit = True
    cur = conn.cursor()
    for n in (2, 3, 4):
        cur.execute(f"SELECT {n}")

    assert _sent()[-3:] == [("SELECT 2", "s2", "true"), ("SELECT 3", "s3", "true"), ("SELECT 4", None, None)]


@responses.activate
def test_an_autocommit_set_with_session_support_keeps_its_session():
    _add_ok("s1")  # SET starts a session
    _add_ok("s2", rows=True)
    conn = _connect(query_settings={"v3_session_support": "true"})
    cur = conn.cursor()

    cur.execute("SET timezone = 'Europe/Berlin'")
    cur.execute("SHOW timezone")

    assert _sent() == [("SET timezone = 'Europe/Berlin'", None, "true"), ("SHOW timezone", "s1", "true")]


@responses.activate
def test_session_state_survives_commit_rollback_and_autocommit_changes():
    _add_ok("s1")  # BEGIN
    _add_ok("s2")  # SET
    _add_ok("s3")  # COMMIT
    _add_ok("s4", rows=True)  # SHOW, autocommit
    _add_ok("s5")  # BEGIN
    _add_ok("s6", rows=True)
    _add_ok("s7")  # ROLLBACK
    _add_ok("s8", rows=True)  # SHOW, autocommit
    conn = _connect(autocommit=False)
    cur = conn.cursor()

    cur.execute("SET timezone = 'Europe/Berlin'")
    conn.commit()
    conn.autocommit = True
    cur.execute("SHOW timezone")
    conn.autocommit = False
    cur.execute("SELECT n FROM t")
    conn.rollback()
    conn.autocommit = True
    cur.execute("SHOW timezone")

    assert _sent() == [
        ("BEGIN", None, "true"),
        ("SET timezone = 'Europe/Berlin'", "s1", "true"),
        ("COMMIT", "s2", "true"),
        ("SHOW timezone", "s3", "true"),
        ("BEGIN", "s4", "true"),
        ("SELECT n FROM t", "s5", "true"),
        ("ROLLBACK", "s6", "true"),
        ("SHOW timezone", "s7", "true"),
    ]


@responses.activate
def test_a_failed_autocommit_statement_keeps_the_session():
    _add_ok("s1")  # SET
    _add_failure("22012", "division by zero")
    _add_ok("s1", rows=True)
    conn = _connect(query_settings={"v3_session_support": "true"})
    cur = conn.cursor()

    cur.execute("SET timezone = 'Europe/Berlin'")
    with pytest.raises(DataError):
        cur.execute("SELECT 1/0")
    cur.execute("SHOW timezone")

    assert [token for _, token, _ in _sent()] == [None, "s1", "s1"]


@pytest.mark.parametrize(
    "error_token, next_token",
    [("s2", "s2"), ("s 2", "s1"), (5, "s1")],  # a malformed token is left out: the current one stays
)
@responses.activate
def test_a_failed_autocommit_statement_continues_with_the_token_its_status_carried(error_token, next_token):
    _add_ok("s1")  # SET
    _add_failure("22012", "division by zero", token=error_token)
    _add_ok(next_token, rows=True)
    conn = _connect(query_settings={"v3_session_support": "true"})
    cur = conn.cursor()

    cur.execute("SET timezone = 'Europe/Berlin'")
    with pytest.raises(DataError) as err:
        cur.execute("SELECT 1/0")
    assert err.value.session_token == (next_token if next_token != "s1" else None)
    cur.execute("SHOW timezone")

    assert [token for _, token, _ in _sent()] == [None, "s1", next_token]


@responses.activate
def test_a_failed_statement_sent_without_a_session_keeps_the_session_its_status_started():
    _add_failure("22023", "invalid time zone", token="s1")  # SET
    _add_ok("s1", rows=True)
    conn = _connect(query_settings={"v3_session_support": "true"})
    cur = conn.cursor()

    with pytest.raises(DataError):
        cur.execute("SET timezone = 'Nowhere'")
    cur.execute("SHOW timezone")

    assert [token for _, token, _ in _sent()] == [None, "s1"]


@responses.activate
def test_an_autocommit_statement_whose_session_is_gone_drops_the_token():
    _add_ok("s1")  # SET
    _add_failure("08003", "the transaction does not exist")  # the session expired
    _add_ok(rows=True)
    conn = _connect(query_settings={"v3_session_support": "true"})
    cur = conn.cursor()

    cur.execute("SET timezone = 'Europe/Berlin'")
    with pytest.raises(OperationalError) as err:
        cur.execute("SHOW timezone")
    assert err.value.sqlstate == "08003"
    cur.execute("SHOW timezone")

    assert [token for _, token, _ in _sent()] == [None, "s1", None]


@pytest.mark.parametrize("end", ["commit", "rollback"])
@responses.activate
def test_a_commit_or_rollback_that_ends_the_session_leaves_later_statements_without_one(end):
    _add_ok("s1")  # BEGIN
    _add_ok("s1")
    _add_ok()  # COMMIT / ROLLBACK: the session ended with the transaction
    _add_ok(rows=True)  # autocommit
    _add_ok("s2")  # BEGIN
    _add_ok("s2")
    conn = _connect(autocommit=False)
    cur = conn.cursor()

    cur.execute("SELECT 1")
    getattr(conn, end)()
    conn.autocommit = True
    cur.execute("SELECT 2")
    conn.autocommit = False
    cur.execute("SELECT 3")

    assert _sent()[2:] == [
        (end.upper(), "s1", "true"),
        ("SELECT 2", None, None),
        ("BEGIN", None, "true"),
        ("SELECT 3", "s2", "true"),
    ]


@responses.activate
def test_a_session_started_without_a_token_never_replaces_the_transaction_token():
    # A SET sent before autocommit was turned off finishes after BEGIN: its
    # session must not take the place of the transaction's.
    set_sent, release_set = threading.Event(), threading.Event()

    def respond(request):
        sql = json.loads(request.body)["sql"]
        if sql.startswith("SET"):
            set_sent.set()
            release_set.wait(5)
            return 200, {"x-hyperdb-status": json.dumps(_status("other"))}, b""
        token = "s1" if sql == "BEGIN" else request.headers[TOKEN_HEADER]
        return 200, {"x-hyperdb-status": json.dumps(_status(token))}, b""

    responses.add_callback(responses.POST, QUERY_URL, callback=respond)
    conn = _connect(query_settings={"v3_session_support": "true"})
    setter = threading.Thread(target=conn.cursor().execute, args=("SET timezone = 'UTC'",))
    setter.start()
    assert set_sent.wait(5)
    conn.autocommit = False
    cur = conn.cursor()
    cur.execute("SELECT 1")
    release_set.set()
    setter.join()
    cur.execute("SELECT 2")

    assert ("SELECT 2", "s1", "true") in _sent()


@responses.activate
def test_a_transaction_block_reuses_the_session_of_the_previous_block():
    _add_ok("s1")
    _add_ok("s1")
    _add_ok("s2")  # COMMIT
    _add_ok("s3")  # BEGIN with s2
    _add_ok("s3")
    _add_ok("s4")  # COMMIT
    conn = _connect()

    for _ in range(2):
        with conn.transaction():
            conn.cursor().execute("SELECT 1")

    assert [token for sql, token, _ in _sent() if sql == "BEGIN"] == [None, "s2"]


# --- failures ---------------------------------------------------------------


@responses.activate
def test_failed_statement_keeps_the_token_and_blocks_further_statements_until_rollback():
    _add_ok("s1")
    _add_failure("22012", "division by zero")
    _add_ok()  # ROLLBACK
    _add_ok("s2")
    _add_ok("s2", rows=True)
    conn = _connect(autocommit=False)
    cur = conn.cursor()

    with pytest.raises(DataError):
        cur.execute("SELECT 1/0")
    with pytest.raises(InternalError) as err:
        conn.cursor().execute("SELECT 1")
    assert err.value.sqlstate == "25P02"
    assert _sql_sent() == ["BEGIN", "SELECT 1/0"]  # the blocked statement was not sent

    conn.rollback()
    cur.execute("SELECT 1")

    assert _sent()[2] == ("ROLLBACK", "s1", "true")
    assert _sql_sent()[3:] == ["BEGIN", "SELECT 1"]


@responses.activate
def test_commit_after_a_failed_statement_rolls_back_and_raises():
    _add_ok("s1")
    _add_failure("42P01", "no such table")
    _add_ok()  # ROLLBACK
    conn = _connect(autocommit=False)

    with pytest.raises(ProgrammingError):
        conn.cursor().execute("SELECT * FROM missing")
    with pytest.raises(OperationalError) as err:
        conn.commit()

    assert err.value.sqlstate == "40000"
    assert _sent()[-1] == ("ROLLBACK", "s1", "true")
    assert "COMMIT" not in _sql_sent()


@responses.activate
def test_sql_rejected_by_the_client_guard_does_not_fail_the_transaction():
    _add_ok("s1")
    _add_ok("s1", rows=True)
    _add_ok("s1", rows=True)
    conn = _connect(autocommit=False)
    cur = conn.cursor()
    cur.execute("SELECT 1")

    with pytest.raises(ProgrammingError):
        cur.execute(42)
    with pytest.raises(ProgrammingError):
        cur.execute("COMMIT")
    with pytest.raises(NotSupportedError):
        cur.execute("INSERT INTO t VALUES (1)")
    cur.execute("SELECT 2")  # still usable: none of those requests was sent

    assert _sql_sent() == ["BEGIN", "SELECT 1", "SELECT 2"]


@responses.activate
def test_writes_are_still_rejected_before_a_transaction_begins():
    conn = _connect(autocommit=False)

    with pytest.raises(NotSupportedError, match="read-only"):
        conn.cursor().execute("INSERT INTO t VALUES (1)")
    assert len(responses.calls) == 0
    conn.commit()  # nothing was opened
    assert len(responses.calls) == 0


def test_sqlstate_class_25_is_an_internal_error():
    error = map_http_error_to_exception(400, "in failed transaction", sqlstate="25P02")
    assert isinstance(error, InternalError)
    assert error.sqlstate == "25P02"


# --- servers without session support ----------------------------------------

_UNKNOWN_SETTING = "unrecognized configuration parameter 'v3_session_support'"


@responses.activate
def test_begin_on_a_server_without_session_support_raises_not_supported_without_a_retry():
    _add_failure("42601", _UNKNOWN_SETTING)
    _add_ok(rows=True)
    conn = _connect(autocommit=False)
    cur = conn.cursor()

    with pytest.raises(NotSupportedError, match="does not support sessions") as raised:
        cur.execute("SELECT n FROM t")

    assert raised.value.sqlstate == "42601"
    assert _UNKNOWN_SETTING in str(raised.value)
    assert _sent() == [("BEGIN", None, "true")]  # the user's statement was never sent
    # No transaction is open, so autocommit can come back on, and plain queries still run.
    conn.autocommit = True
    cur.execute("SELECT n FROM t")
    assert cur.fetchall() == [(1,)]
    assert _sent()[1:] == [("SELECT n FROM t", None, None)]


@responses.activate
def test_an_opted_in_statement_on_a_server_without_session_support_raises_not_supported_once():
    _add_failure("42601", _UNKNOWN_SETTING)
    conn = _connect(query_settings={"v3_session_support": "true"})

    with pytest.raises(NotSupportedError, match="does not support sessions"):
        conn.cursor().execute("SET timezone = 'Europe/Berlin'")

    # Sent once, and never again without the setting.
    assert _sent() == [("SET timezone = 'Europe/Berlin'", None, "true")]


@pytest.mark.parametrize(
    "query_settings, message",
    [
        ({"v3_session_support": "true"}, 'syntax error at or near "SELEC"'),
        (None, _UNKNOWN_SETTING),  # the setting was not sent, so the error is not about it
    ],
)
@responses.activate
def test_other_42601_errors_stay_programming_errors(query_settings, message):
    _add_failure("42601", message)
    conn = _connect(query_settings=query_settings)

    with pytest.raises(ProgrammingError) as raised:
        conn.cursor().execute("SELEC 1")

    assert type(raised.value) is ProgrammingError
    assert len(_sent()) == 1


# --- commit outcomes --------------------------------------------------------


@responses.activate
def test_commit_conflict_raises_rolls_back_and_releases_the_transaction():
    _add_ok("s1")
    _add_ok("s1")
    _add_failure("40001", "could not serialize access", http_status=409)
    _add_ok()  # ROLLBACK
    conn = _connect(autocommit=False)
    conn.cursor().execute("SELECT 1")

    with pytest.raises(OperationalError) as err:
        conn.commit()

    assert err.value.sqlstate == "40001"
    assert _sent()[-2:] == [("COMMIT", "s1", "true"), ("ROLLBACK", "s1", "true")]
    conn.rollback()  # the transaction is over: nothing more is sent
    assert len(responses.calls) == 4


@responses.activate
def test_a_refused_commit_rolls_back_with_the_token_its_status_carried():
    _add_ok("s1")
    _add_ok("s1")
    _add_failure("40001", "could not serialize access", http_status=409, token="s2")
    _add_ok("s3")  # ROLLBACK
    _add_ok("s4")  # BEGIN in the session the ROLLBACK left
    _add_ok("s4")
    conn = _connect(autocommit=False)
    cur = conn.cursor()
    cur.execute("SELECT 1")

    with pytest.raises(OperationalError):
        conn.commit()
    cur.execute("SELECT 2")

    assert _sent()[2:] == [
        ("COMMIT", "s1", "true"),
        ("ROLLBACK", "s2", "true"),
        ("BEGIN", "s3", "true"),
        ("SELECT 2", "s4", "true"),
    ]


@responses.activate
def test_commit_without_a_response_is_unknown_and_not_retried_or_rolled_back():
    _add_ok("s1")
    _add_ok("s1")
    responses.add(responses.POST, QUERY_URL, body=requests.ConnectionError("connection reset"))
    conn = _connect(autocommit=False)
    conn.cursor().execute("SELECT 1")

    with pytest.raises(OperationalError) as err:
        conn.commit()

    assert err.value.sqlstate == "08007"
    assert "outcome unknown" in str(err.value)
    assert _sql_sent() == ["BEGIN", "SELECT 1", "COMMIT"]


@pytest.mark.parametrize("http_status", [500, 502, 503, 504])
@responses.activate
def test_commit_answered_without_a_query_status_is_unknown_and_not_rolled_back(http_status):
    _add_ok("s1")
    _add_ok("s1")
    responses.add(  # COMMIT, answered by a gateway rather than the query service
        responses.POST, QUERY_URL, body="<html>Bad Gateway</html>", content_type="text/html", status=http_status
    )
    _add_ok("t1")
    _add_ok("t1")
    conn = _connect(autocommit=False)
    cur = conn.cursor()
    cur.execute("SELECT 1")

    with pytest.raises(OperationalError) as err:
        conn.commit()
    assert err.value.sqlstate == "08007"
    cur.execute("SELECT 2")

    assert _sent()[2:] == [("COMMIT", "s1", "true"), ("BEGIN", None, "true"), ("SELECT 2", "t1", "true")]


@responses.activate
def test_a_server_error_the_commit_status_reports_is_raised_and_rolled_back():
    _add_ok("s1")
    _add_ok("s1")
    _add_failure("XX000", "internal error", http_status=500)  # COMMIT
    _add_ok()  # ROLLBACK
    conn = _connect(autocommit=False)
    conn.cursor().execute("SELECT 1")

    with pytest.raises(DatabaseError) as err:
        conn.commit()

    assert err.value.sqlstate == "XX000"
    assert _sent()[-2:] == [("COMMIT", "s1", "true"), ("ROLLBACK", "s1", "true")]


@pytest.mark.parametrize(
    "headers",
    [
        {},
        {"x-hyperdb-status": "not json"},
        {"x-hyperdb-status": "[]"},
        {"x-hyperdb-status": json.dumps(_status(7))},  # a token that is not a string
    ],
    ids=["no status header", "status not JSON", "status not an object", "bad field type"],
)
@responses.activate
def test_commit_with_an_undecodable_response_is_unknown_and_not_rolled_back(headers):
    _add_ok("s1")
    _add_ok("s1")
    responses.add(responses.POST, QUERY_URL, body=b"", headers=headers, status=200)
    conn = _connect(autocommit=False)
    conn.cursor().execute("SELECT 1")

    with pytest.raises(OperationalError) as err:
        conn.commit()

    assert err.value.sqlstate == "08007"
    assert "outcome unknown" in str(err.value)
    assert _sql_sent() == ["BEGIN", "SELECT 1", "COMMIT"]


@pytest.mark.parametrize(
    "poll",
    [
        {"status": 503},
        {"body": "not json", "status": 200},
        {"body": requests.ConnectionError("connection reset")},
        # Even an error status from the server: the client cannot tell the
        # commit's own error from a failed status lookup.
        {"status": 409, "headers": {"x-hyperdb-status": json.dumps({"error": {"error": "40001", "message": "x"}})}},
    ],
    ids=["503", "malformed JSON", "no response", "error status"],
)
@responses.activate
def test_commit_whose_status_cannot_be_obtained_is_unknown_and_not_rolled_back(monkeypatch, poll):
    monkeypatch.setattr(DataCloudQueryClient, "MAX_RETRIES", 0)
    _add_ok("s1")
    _add_ok("s1")
    _add_ok("s1", queryId="qc", completionStatus="RUNNING", progress=0.0)  # COMMIT still running
    responses.add(responses.GET, f"{QUERY_URL}/qc", **poll)
    _add_ok("t1")  # BEGIN in a new session
    _add_ok("t1")
    conn = _connect(autocommit=False)
    cur = conn.cursor()
    cur.execute("SELECT 1")

    with pytest.raises(OperationalError) as err:
        conn.commit()

    assert err.value.sqlstate == "08007"
    assert "outcome unknown" in str(err.value)
    cur.execute("SELECT 2")
    assert _sent()[2:] == [("COMMIT", "s1", "true"), ("BEGIN", None, "true"), ("SELECT 2", "t1", "true")]


@responses.activate
def test_commit_whose_poll_gives_up_is_unknown(monkeypatch):
    def give_up(self, query_id, *args, **kwargs):
        raise OperationalError("Query timed out after 300 seconds")

    monkeypatch.setattr(DataCloudQueryClient, "poll_until_complete", give_up)
    _add_ok("s1")
    _add_ok("s1")
    _add_ok("s1", queryId="qc", completionStatus="RUNNING", progress=0.0)
    conn = _connect(autocommit=False)
    conn.cursor().execute("SELECT 1")

    with pytest.raises(OperationalError) as err:
        conn.commit()

    assert err.value.sqlstate == "08007"
    assert "ROLLBACK" not in _sql_sent()


@responses.activate
def test_a_failed_row_fetch_keeps_the_token_of_the_completed_status_for_rollback(monkeypatch):
    monkeypatch.setattr(DataCloudQueryClient, "MAX_RETRIES", 0)
    _add_ok("s1")  # BEGIN
    _add_ok("s1", queryId="q2", completionStatus="RUNNING", progress=0.0)
    completed = _status("s2", queryId="q2", completionStatus="RESULTS_PRODUCED", rowCount=1, chunkCount=1)
    responses.add(responses.GET, f"{QUERY_URL}/q2", json=completed, status=200)
    responses.add(responses.GET, f"{QUERY_URL}/q2/rows", status=503)
    _add_ok("s3")  # ROLLBACK
    conn = _connect(autocommit=False)
    cur = conn.cursor()

    with pytest.raises(DatabaseError):
        cur.execute("SELECT n FROM t")
    conn.rollback()

    assert _sent()[-1] == ("ROLLBACK", "s2", "true")


@pytest.mark.parametrize("autocommit", [False, True])
@responses.activate
def test_an_undecodable_inline_result_keeps_the_token_of_its_completed_status(autocommit):
    _add_ok("s1")  # BEGIN, or the SET that starts the session
    status = _status("s2", completionStatus="RESULTS_PRODUCED", rowCount=1, chunkCount=1)
    headers = {"x-hyperdb-status": json.dumps(status)}
    responses.add(responses.POST, QUERY_URL, body=b"not an arrow stream", headers=headers, status=200)
    _add_ok("s3", rows=True)  # ROLLBACK, or the next autocommit statement
    if autocommit:
        conn = _connect(query_settings={"v3_session_support": "true"})
        conn.cursor().execute("SET timezone = 'Europe/Berlin'")
    else:
        conn = _connect(autocommit=False)
    cur = conn.cursor()

    with pytest.raises(OperationalError):
        cur.execute("SELECT n FROM t")
    if autocommit:
        cur.execute("SHOW timezone")
    else:
        conn.rollback()

    assert _sent()[-1] == ("SHOW timezone" if autocommit else "ROLLBACK", "s2", "true")


@pytest.mark.parametrize("asynchronous", [False, True])
@responses.activate
def test_a_failed_statement_in_a_transaction_hands_the_token_its_status_carried_to_the_rollback(asynchronous):
    _add_ok("s1")  # BEGIN
    if asynchronous:
        _add_ok("s1", queryId="q2", completionStatus="RUNNING", progress=0.0)
        headers = _failure_headers("22012", "division by zero", token="s2")
        responses.add(responses.GET, f"{QUERY_URL}/q2", body="", headers=headers, status=400)
    else:
        _add_failure("22012", "division by zero", token="s2")
    _add_ok("s3")  # ROLLBACK
    conn = _connect(autocommit=False)
    cur = conn.cursor()

    with pytest.raises(DataError):
        cur.execute("SELECT 1/0")
    conn.rollback()

    assert _sent()[-1] == ("ROLLBACK", "s2", "true")


@responses.activate
def test_a_failed_row_fetch_in_autocommit_keeps_the_token_of_the_completed_status(monkeypatch):
    monkeypatch.setattr(DataCloudQueryClient, "MAX_RETRIES", 0)
    _add_ok("s1")  # SET
    _add_ok("s1", queryId="q2", completionStatus="RUNNING", progress=0.0)
    completed = _status("s2", queryId="q2", completionStatus="RESULTS_PRODUCED", rowCount=1, chunkCount=1)
    responses.add(responses.GET, f"{QUERY_URL}/q2", json=completed, status=200)
    responses.add(responses.GET, f"{QUERY_URL}/q2/rows", status=503)
    _add_ok("s3", rows=True)
    conn = _connect(query_settings={"v3_session_support": "true"})
    cur = conn.cursor()
    cur.execute("SET timezone = 'Europe/Berlin'")

    with pytest.raises(DatabaseError):
        cur.execute("SELECT n FROM t")
    cur.execute("SHOW timezone")

    assert _sent()[-1] == ("SHOW timezone", "s2", "true")


# --- rollback / close -------------------------------------------------------


@responses.activate
def test_rollback_server_error_raises_but_ends_the_transaction():
    _add_ok("s1")
    _add_ok("s1", rows=True)
    _add_failure("XX000", "internal error", http_status=500)
    conn = _connect(autocommit=False)
    conn.cursor().execute("SELECT 1")

    with pytest.raises(DatabaseError):
        conn.rollback()
    sent = len(responses.calls)
    conn.rollback()
    assert len(responses.calls) == sent


@responses.activate
def test_close_rolls_back_an_open_transaction():
    _add_ok("s1")
    _add_ok("s1")
    _add_ok()
    conn = _connect(autocommit=False)
    conn.cursor().execute("SELECT 1")

    conn.close()

    assert _sent()[-1] == ("ROLLBACK", "s1", "true")
    assert conn.closed


@responses.activate
def test_close_ignores_rollback_errors_and_still_closes():
    _add_ok("s1")
    _add_ok("s1")
    _add_failure("XX000", "internal error", http_status=500)
    conn = _connect(autocommit=False)
    conn.cursor().execute("SELECT 1")

    with conn:
        pass  # __exit__ closes

    assert conn.closed
    with pytest.raises(InterfaceError):
        conn.commit()


@responses.activate
def test_close_does_not_wait_forever_for_a_running_statement(monkeypatch):
    monkeypatch.setattr(connection_module, "_CLOSE_WAIT_SECONDS", 0.05)
    _add_ok("s1")
    _add_ok("s1")
    conn = _connect(autocommit=False)
    conn.cursor().execute("SELECT 1")

    with conn._statement_lock:  # stands in for a statement running on another thread
        conn.close()

    assert conn.closed
    assert "ROLLBACK" not in _sql_sent()  # left to the server's transaction expiry


# --- concurrency ------------------------------------------------------------


@responses.activate
def test_statements_from_several_threads_never_overlap_in_a_transaction():
    active, peak = [0], [0]
    lock = threading.Lock()

    def respond(request):
        with lock:
            active[0] += 1
            peak[0] = max(peak[0], active[0])
        time.sleep(0.05)
        with lock:
            active[0] -= 1
        return 200, {"x-hyperdb-status": json.dumps(_status("s1"))}, b""

    responses.add_callback(responses.POST, QUERY_URL, callback=respond)
    conn = _connect(autocommit=False)
    errors = []

    def run(n):
        try:
            conn.cursor().execute(f"SELECT {n}")
        except Exception as error:  # surfaced below
            errors.append(error)

    threads = [threading.Thread(target=run, args=(n,)) for n in range(3)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    conn.commit()

    assert errors == []
    assert peak[0] == 1
    assert _sql_sent().count("BEGIN") == 1
    assert _sql_sent()[-1] == "COMMIT"


@responses.activate
def test_autocommit_statements_in_a_session_never_overlap():
    active, peak = [0], [0]
    lock = threading.Lock()

    def respond(request):
        with lock:
            active[0] += 1
            peak[0] = max(peak[0], active[0])
        time.sleep(0.05)
        with lock:
            active[0] -= 1
        return 200, {"x-hyperdb-status": json.dumps(_status("s1"))}, b""

    responses.add_callback(responses.POST, QUERY_URL, callback=respond)
    conn = _connect(query_settings={"v3_session_support": "true"})
    conn.cursor().execute("SET timezone = 'UTC'")
    errors = []

    def run(n):
        try:
            conn.cursor().execute(f"SELECT {n}")
        except Exception as error:  # surfaced below
            errors.append(error)

    threads = [threading.Thread(target=run, args=(n,)) for n in range(3)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert errors == []
    assert peak[0] == 1
    assert all(token == "s1" for _, token, _ in _sent()[1:])


@responses.activate
def test_autocommit_statements_without_a_session_still_run_side_by_side():
    both_sent = threading.Barrier(2, timeout=5)  # broken if the statements ran one at a time

    def respond(request):
        both_sent.wait()
        return 200, {"x-hyperdb-status": json.dumps(_status())}, b""

    responses.add_callback(responses.POST, QUERY_URL, callback=respond)
    conn = _connect()
    errors = []

    def run(n):
        try:
            conn.cursor().execute(f"SELECT {n}")
        except Exception as error:  # surfaced below
            errors.append(error)

    threads = [threading.Thread(target=run, args=(n,)) for n in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert errors == []


# --- autocommit attribute ---------------------------------------------------


@responses.activate
def test_autocommit_cannot_change_while_a_transaction_is_open():
    _add_ok("s1")
    _add_ok("s1", rows=True)
    _add_ok()
    conn = _connect(autocommit=False)
    conn.cursor().execute("SELECT 1")

    with pytest.raises(ProgrammingError, match="transaction is open"):
        conn.autocommit = True
    conn.autocommit = False  # unchanged value is fine
    conn.commit()
    conn.autocommit = True
    assert conn.autocommit is True


@responses.activate
def test_autocommit_can_be_turned_off_after_connecting():
    _add_ok("s1")
    _add_ok("s1")
    conn = _connect()

    conn.autocommit = False
    conn.cursor().execute("SELECT 1")

    assert _sql_sent() == ["BEGIN", "SELECT 1"]


@responses.activate
def test_autocommit_must_be_a_bool():
    conn = _connect()
    with pytest.raises(ProgrammingError, match="bool"):
        conn.autocommit = 0
    with pytest.raises(ProgrammingError, match="bool"):
        _connect(autocommit="no")
    with pytest.raises(ProgrammingError, match="bool"):
        sfdc.connect(auth_type="username_password", username="u", password="p", client_id="c", autocommit=None)
    assert len(responses.calls) == 0


def test_connection_checks_autocommit_before_asking_for_the_tenant_endpoint():
    provider = Mock()
    with pytest.raises(ProgrammingError, match="bool"):
        Connection(provider, autocommit=1)
    provider.get_tenant_endpoint.assert_not_called()


def test_autocommit_on_a_closed_connection_raises():
    conn = _connect()
    conn.close()
    with pytest.raises(InterfaceError):
        conn.autocommit = False


# --- transaction() context manager ------------------------------------------


@responses.activate
def test_transaction_block_commits_and_restores_autocommit():
    _add_ok("s1")
    _add_ok("s1")
    _add_ok()
    conn = _connect()

    with conn.transaction() as same:
        assert same is conn and conn.autocommit is False
        conn.cursor().execute("SELECT 1")

    assert conn.autocommit is True
    assert _sent()[-1] == ("COMMIT", "s1", "true")


@responses.activate
def test_transaction_block_rolls_back_on_error_and_keeps_the_error():
    _add_ok("s1")
    _add_ok("s1")
    _add_failure("XX000", "internal error", http_status=500)  # must not replace the caller's error
    conn = _connect()

    with pytest.raises(KeyError):
        with conn.transaction():
            conn.cursor().execute("SELECT 1")
            raise KeyError("app failure")

    assert conn.autocommit is True
    assert _sent()[-1] == ("ROLLBACK", "s1", "true")


@responses.activate
def test_transaction_block_refuses_to_nest_in_an_open_transaction():
    _add_ok("s1")
    _add_ok("s1", rows=True)
    conn = _connect(autocommit=False)
    conn.cursor().execute("SELECT 1")

    with pytest.raises(ProgrammingError, match="already open"):
        with conn.transaction():
            pass
    assert conn.autocommit is False


@responses.activate
def test_transaction_block_refuses_to_nest_before_its_first_statement():
    # BEGIN is lazy, so the outer block has no server transaction yet.
    _add_ok("s1")
    _add_ok("s1")
    _add_ok("s1")
    _add_ok()
    conn = _connect()

    with conn.transaction():
        with pytest.raises(ProgrammingError, match="cannot be nested"):
            with conn.transaction():
                pass
        assert conn.autocommit is False
        conn.cursor().execute("SELECT 1")
        conn.cursor().execute("SELECT 2")

    assert _sql_sent() == ["BEGIN", "SELECT 1", "SELECT 2", "COMMIT"]
    assert conn.autocommit is True


@responses.activate
def test_autocommit_cannot_change_inside_a_transaction_block():
    _add_ok("s1")
    _add_ok("s1")
    _add_ok()
    conn = _connect()

    with conn.transaction():
        with pytest.raises(ProgrammingError, match="inside a transaction"):
            conn.autocommit = True
        conn.autocommit = False  # same value: allowed
        conn.cursor().execute("SELECT 1")

    assert _sql_sent() == ["BEGIN", "SELECT 1", "COMMIT"]
    assert conn.autocommit is True
    conn.autocommit = False  # the block no longer holds it
    assert conn.autocommit is False


@responses.activate
def test_commit_and_rollback_cannot_be_called_inside_a_transaction_block():
    _add_ok("s1")
    _add_ok("s1")
    _add_ok("s1")
    _add_ok()
    conn = _connect()

    with conn.transaction():
        conn.cursor().execute("SELECT 1")
        with pytest.raises(ProgrammingError, match="commits when it ends"):
            conn.commit()
        with pytest.raises(ProgrammingError, match="raise an exception"):
            conn.rollback()
        conn.cursor().execute("SELECT 2")

    # Still one transaction, committed once by the block.
    assert _sql_sent() == ["BEGIN", "SELECT 1", "SELECT 2", "COMMIT"]
    conn.commit()  # allowed again once the block ends
    conn.rollback()
    assert len(responses.calls) == 4


# --- SQL guard --------------------------------------------------------------


@pytest.mark.parametrize("autocommit", [True, False])
@pytest.mark.parametrize(
    "sql",
    [
        "BEGIN",
        "start transaction",
        "COMMIT",
        "end",
        "ROLLBACK",
        "abort",
        "SAVEPOINT s1",
        "RELEASE SAVEPOINT s1",
        "/* c */ -- x\n  commit;",
    ],
)
@responses.activate
def test_transaction_control_sql_is_rejected_without_a_request(sql, autocommit):
    conn = _connect(autocommit=autocommit)
    with pytest.raises(ProgrammingError, match="commit\\(\\) and rollback\\(\\)"):
        conn.cursor().execute(sql)
    assert len(responses.calls) == 0


@pytest.mark.parametrize("sql", ["SELECT 1", "WITH x AS (SELECT 1) SELECT * FROM x", "(SELECT 1)", "BEGINNING"])
@responses.activate
def test_guard_matches_whole_first_words(sql):
    _add_ok()
    _connect().cursor().execute(sql)
    assert _sql_sent() == [sql]
