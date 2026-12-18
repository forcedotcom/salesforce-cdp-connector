"""Tests for transactions (autocommit off) over LocalClient and Hyper's session tokens.

BEGIN/COMMIT/ROLLBACK run as statements on POST /v3/query with the query
setting v3_session_support=true. Each final status carries the session token
for the next statement. The HTTP spelling is assumed until Hyper's HTTP API
defines it: "sessionToken" in the status and the request body, plus the token
as the x-hyperdb-query-id routing header of transactional requests.
"""

import json
import threading
import time

import pyarrow as pa
import pytest
import requests
import responses

import salesforce_datacloud_connector as sfdc
from salesforce_datacloud_connector import connection as connection_module
from salesforce_datacloud_connector.api.client import DataCloudQueryClient
from salesforce_datacloud_connector.api.local_client import LocalClient
from salesforce_datacloud_connector.api.protocol import TransactionalQueryClient
from salesforce_datacloud_connector.connection import Connection
from salesforce_datacloud_connector.cursor import check_sql_operation
from salesforce_datacloud_connector.exceptions import (
    DatabaseError,
    InterfaceError,
    InternalError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
)

from ._arrow_fixtures import build_arrow_ipc_bytes

ENDPOINT = "http://localhost:8080"
QUERY_URL = f"{ENDPOINT}/v3/query"
ROUTING_HEADER = "x-hyperdb-query-id"


def _status(token=None, **fields):
    status = {"queryId": "q1", "completionStatus": "FINISHED", "progress": 1.0, "rowCount": 0, "chunkCount": 0}
    if token is not None:
        status["sessionToken"] = token
    status.update(fields)
    return status


def _add_ok(token=None, *, rows=False, **fields):
    """Queue a successful, complete response to the next POST /v3/query."""
    body = b""
    if rows:
        body = build_arrow_ipc_bytes([pa.field("n", pa.int32(), nullable=False)], [(1,)])
        fields = {"completionStatus": "RESULTS_PRODUCED", "rowCount": 1, "chunkCount": 1, **fields}
    headers = {"x-hyperdb-status": json.dumps(_status(token, **fields))}
    responses.add(responses.POST, QUERY_URL, body=body, headers=headers, status=200)


def _add_failure(sqlstate, message="failed", http_status=400):
    """Queue a failed response to the next POST /v3/query."""
    status = {"queryId": None, "completionStatus": "ERROR", "chunkCount": 0, "rowCount": 0}
    status["error"] = {"error": sqlstate, "message": message}
    headers = {"x-hyperdb-status": json.dumps(status)}
    responses.add(responses.POST, QUERY_URL, body="", headers=headers, status=http_status)


def _sent():
    """(sql, body sessionToken, routing header, v3_session_support) for each POST /v3/query."""
    sent = []
    for call in responses.calls:
        if call.request.method != "POST":
            continue
        body = json.loads(call.request.body)
        sent.append(
            (
                body["sql"],
                body.get("sessionToken"),
                call.request.headers.get(ROUTING_HEADER),
                body.get("settings", {}).get("v3_session_support"),
            )
        )
    return sent


def _sql_sent():
    return [sql for sql, _, _, _ in _sent()]


# --- autocommit on (default) ------------------------------------------------


@responses.activate
def test_default_autocommit_sends_no_session_setting_token_or_header():
    _add_ok()
    _add_ok(rows=True)
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT)
    assert conn.autocommit is True

    conn.cursor().execute("INSERT INTO t VALUES (1)")
    with conn.execute_arrow_query("SELECT 1") as reader:
        list(reader)
    conn.commit()
    conn.rollback()
    conn.close()

    assert _sent() == [("INSERT INTO t VALUES (1)", None, None, None), ("SELECT 1", None, None, None)]


# --- begin / statements / commit --------------------------------------------


@responses.activate
def test_statements_run_in_one_transaction_with_the_token_and_commit():
    _add_ok("s1")  # BEGIN
    _add_ok("s1")  # INSERT
    _add_ok("s1", rows=True)  # SELECT
    _add_ok()  # COMMIT ends the block
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, autocommit=False)

    conn.cursor().execute("INSERT INTO t VALUES (1)")
    with conn.execute_arrow_query("SELECT n FROM t") as reader:
        assert sum(len(batch) for batch in reader) == 1
    conn.commit()

    assert _sent() == [
        ("BEGIN", None, None, "true"),
        ("INSERT INTO t VALUES (1)", "s1", "s1", "true"),
        ("SELECT n FROM t", "s1", "s1", "true"),
        ("COMMIT", "s1", "s1", "true"),
    ]


@responses.activate
def test_after_commit_the_next_statement_begins_a_new_transaction():
    _add_ok("s1")
    _add_ok("s1")
    _add_ok()
    _add_ok("s2")
    _add_ok("s2")
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, autocommit=False)
    cur = conn.cursor()

    cur.execute("INSERT INTO t VALUES (1)")
    conn.commit()
    cur.execute("INSERT INTO t VALUES (2)")

    assert _sql_sent() == ["BEGIN", "INSERT INTO t VALUES (1)", "COMMIT", "BEGIN", "INSERT INTO t VALUES (2)"]
    assert _sent()[-1][1:3] == ("s2", "s2")


@responses.activate
def test_each_final_status_replaces_the_token():
    _add_ok("s1")
    _add_ok("s2")
    _add_ok("s3")
    _add_ok()
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, autocommit=False)
    cur = conn.cursor()

    cur.execute("INSERT INTO t VALUES (1)")
    cur.execute("INSERT INTO t VALUES (2)")
    conn.commit()

    assert [token for _, token, _, _ in _sent()] == [None, "s1", "s2", "s3"]


@responses.activate
def test_a_final_status_without_a_token_ends_the_transaction():
    _add_ok("s1")  # BEGIN
    _add_ok()  # the statement's status has no token: the server ended the block
    _add_ok("s2")  # BEGIN again
    _add_ok("s2")
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, autocommit=False)
    cur = conn.cursor()

    cur.execute("INSERT INTO t VALUES (1)")
    conn.commit()  # nothing open: nothing is sent
    cur.execute("INSERT INTO t VALUES (2)")

    assert _sql_sent() == ["BEGIN", "INSERT INTO t VALUES (1)", "BEGIN", "INSERT INTO t VALUES (2)"]
    assert conn.autocommit is False


@responses.activate
def test_commit_and_rollback_without_a_statement_send_nothing():
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, autocommit=False)
    conn.commit()
    conn.rollback()
    assert len(responses.calls) == 0


@responses.activate
def test_begin_sends_databases_context_headers_and_settings():
    _add_ok("s1")
    _add_ok("s1", rows=True)
    dbs = [{"path": "/tmp/x.hyper", "alias": "x"}]
    conn = sfdc.connect(
        auth_type="none",
        tenant_endpoint=ENDPOINT,
        headers={"ctx-tenant-id": "a360/env/abc"},
        databases=dbs,
        autocommit=False,
    )

    conn.cursor().execute("SELECT 1")

    begin = responses.calls[0].request
    body = json.loads(begin.body)
    assert body["sql"] == "BEGIN"
    assert body["databases"] == dbs
    assert body["settings"]["v3_session_support"] == "true"
    assert begin.headers["ctx-tenant-id"] == "a360/env/abc"
    assert ROUTING_HEADER not in begin.headers


@responses.activate
def test_an_asynchronous_begin_is_polled_before_the_first_statement():
    _add_ok(queryId="qb", completionStatus="RUNNING", progress=0.0)
    responses.add(responses.GET, f"{QUERY_URL}/qb", json=_status("s1", queryId="qb"), status=200)
    _add_ok("s1")
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, autocommit=False)

    conn.cursor().execute("INSERT INTO t VALUES (1)")

    assert [c.request.method for c in responses.calls] == ["POST", "GET", "POST"]
    assert _sent()[-1][1:3] == ("s1", "s1")


@responses.activate
def test_the_token_comes_from_the_polled_final_status_and_polls_carry_no_token():
    _add_ok("s1")  # BEGIN
    _add_ok("s1", queryId="q2", completionStatus="RUNNING", progress=0.0)
    responses.add(responses.GET, f"{QUERY_URL}/q2", json=_status("s2", queryId="q2"), status=200)
    _add_ok("s2")
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, autocommit=False)
    cur = conn.cursor()

    cur.execute("UPDATE t SET n = 2")
    cur.execute("INSERT INTO t VALUES (3)")

    poll = next(c.request for c in responses.calls if c.request.method == "GET")
    assert ROUTING_HEADER not in poll.headers
    assert "sessionToken" not in poll.url
    assert _sent()[-1][1:3] == ("s2", "s2")


@pytest.mark.parametrize("token_field", [{}, {"sessionToken": ""}])
@responses.activate
def test_begin_without_a_token_fails_and_no_transaction_is_kept(token_field):
    _add_ok(**token_field)
    _add_ok("s1")
    _add_ok("s1")
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, autocommit=False)
    cur = conn.cursor()

    with pytest.raises(OperationalError, match="no session token"):
        cur.execute("INSERT INTO t VALUES (1)")
    cur.execute("INSERT INTO t VALUES (1)")  # begins again

    assert _sql_sent() == ["BEGIN", "BEGIN", "INSERT INTO t VALUES (1)"]


@responses.activate
def test_a_malformed_token_is_an_error_and_keeps_the_previous_token():
    _add_ok("s1")
    _add_ok(sessionToken=42)
    _add_ok()  # ROLLBACK
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, autocommit=False)

    with pytest.raises(OperationalError, match="unexpected field types"):
        conn.cursor().execute("INSERT INTO t VALUES (1)")
    conn.rollback()

    assert _sent()[-1] == ("ROLLBACK", "s1", "s1", "true")


def test_the_routing_header_cannot_be_set_by_the_caller():
    with pytest.raises(ValueError, match="cannot be overridden"):
        sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, headers={"X-HyperDB-Query-Id": "x"})


@responses.activate
def test_dml_rowcount_is_unknown_and_select_rowcount_is_the_result_rows():
    _add_ok()
    _add_ok(rows=True)
    cur = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT).cursor()

    cur.execute("INSERT INTO t VALUES (1)")
    assert cur.description is None and cur.rowcount == -1
    cur.execute("SELECT n FROM t")
    assert cur.rowcount == 1


# --- failures ---------------------------------------------------------------


@responses.activate
def test_failed_statement_keeps_the_token_and_blocks_further_statements_until_rollback():
    _add_ok("s1")
    _add_failure("22012", "division by zero")
    _add_ok()  # ROLLBACK
    _add_ok("s2")
    _add_ok("s2", rows=True)
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, autocommit=False)
    cur = conn.cursor()

    with pytest.raises(DatabaseError):
        cur.execute("SELECT 1/0")
    with pytest.raises(InternalError) as err:
        conn.cursor().execute("SELECT 1")
    assert err.value.sqlstate == "25P02"
    with pytest.raises(InternalError):
        conn.execute_arrow_query("SELECT 1")
    assert _sql_sent() == ["BEGIN", "SELECT 1/0"]  # the blocked statements were not sent

    conn.rollback()
    cur.execute("SELECT 1")

    assert _sent()[2] == ("ROLLBACK", "s1", "s1", "true")
    assert _sql_sent()[3:] == ["BEGIN", "SELECT 1"]


@responses.activate
def test_commit_after_a_failed_statement_rolls_back_and_raises():
    _add_ok("s1")
    _add_failure("42P01", "no such table")
    _add_ok()  # ROLLBACK
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, autocommit=False)

    with pytest.raises(ProgrammingError):
        conn.cursor().execute("SELECT * FROM missing")
    with pytest.raises(OperationalError) as err:
        conn.commit()

    assert err.value.sqlstate == "40000"
    assert _sent()[-1] == ("ROLLBACK", "s1", "s1", "true")
    assert "COMMIT" not in _sql_sent()


@responses.activate
def test_failed_arrow_query_fails_the_transaction():
    _add_ok("s1")
    _add_failure("42601", "syntax error")
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, autocommit=False)

    with pytest.raises(ProgrammingError):
        conn.execute_arrow_query("SELEC 1")
    with pytest.raises(InternalError):
        conn.cursor().execute("SELECT 1")


@responses.activate
def test_sql_rejected_by_the_client_guard_does_not_fail_the_transaction():
    _add_ok("s1")
    _add_ok("s1", rows=True)
    _add_ok("s1", rows=True)
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, autocommit=False)
    cur = conn.cursor()
    cur.execute("SELECT 1")

    with pytest.raises(ProgrammingError):
        cur.execute(42)
    with pytest.raises(ProgrammingError):
        cur.execute("COMMIT")
    cur.execute("SELECT 2")  # still usable: neither request was sent

    assert _sql_sent() == ["BEGIN", "SELECT 1", "SELECT 2"]


# --- commit outcomes --------------------------------------------------------


@responses.activate
def test_commit_conflict_raises_rolls_back_and_releases_the_transaction():
    _add_ok("s1")
    _add_ok("s1")
    _add_failure("40001", "could not serialize access", http_status=409)
    _add_ok()  # ROLLBACK
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, autocommit=False)
    conn.cursor().execute("UPDATE t SET n = 1")

    with pytest.raises(OperationalError) as err:
        conn.commit()

    assert err.value.sqlstate == "40001"
    assert _sent()[-2:] == [("COMMIT", "s1", "s1", "true"), ("ROLLBACK", "s1", "s1", "true")]
    conn.rollback()  # the transaction is over: nothing more is sent
    assert len(responses.calls) == 4


@responses.activate
def test_commit_without_a_response_is_unknown_and_not_retried_or_rolled_back():
    _add_ok("s1")
    _add_ok("s1")
    responses.add(responses.POST, QUERY_URL, body=requests.ConnectionError("connection reset"))
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, autocommit=False)
    conn.cursor().execute("INSERT INTO t VALUES (1)")

    with pytest.raises(OperationalError) as err:
        conn.commit()

    assert err.value.sqlstate == "08007"
    assert "outcome unknown" in str(err.value)
    assert _sql_sent() == ["BEGIN", "INSERT INTO t VALUES (1)", "COMMIT"]


@responses.activate
def test_commit_whose_poll_gives_up_is_unknown(monkeypatch):
    def give_up(self, query_id, *args, **kwargs):
        raise OperationalError("Query timed out after 300 seconds")

    monkeypatch.setattr(LocalClient, "poll_until_complete", give_up)
    _add_ok("s1")
    _add_ok("s1")
    _add_ok("s1", queryId="qc", completionStatus="RUNNING", progress=0.0)
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, autocommit=False)
    conn.cursor().execute("INSERT INTO t VALUES (1)")

    with pytest.raises(OperationalError) as err:
        conn.commit()

    assert err.value.sqlstate == "08007"
    assert "ROLLBACK" not in _sql_sent()


# --- rollback / close -------------------------------------------------------


@responses.activate
def test_rollback_server_error_raises_but_ends_the_transaction():
    _add_ok("s1")
    _add_ok("s1", rows=True)
    _add_failure("XX000", "internal error", http_status=500)
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, autocommit=False)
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
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, autocommit=False)
    conn.cursor().execute("INSERT INTO t VALUES (1)")

    conn.close()

    assert _sent()[-1] == ("ROLLBACK", "s1", "s1", "true")
    assert conn.closed


@responses.activate
def test_close_ignores_rollback_errors_and_still_closes():
    _add_ok("s1")
    _add_ok("s1")
    _add_failure("XX000", "internal error", http_status=500)
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, autocommit=False)
    conn.cursor().execute("INSERT INTO t VALUES (1)")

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
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, autocommit=False)
    conn.cursor().execute("INSERT INTO t VALUES (1)")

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
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, autocommit=False)
    errors = []

    def run(n):
        try:
            conn.cursor().execute(f"INSERT INTO t VALUES ({n})")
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


# --- autocommit attribute ---------------------------------------------------


@responses.activate
def test_autocommit_cannot_change_while_a_transaction_is_open():
    _add_ok("s1")
    _add_ok("s1", rows=True)
    _add_ok()
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, autocommit=False)
    conn.cursor().execute("SELECT 1")

    with pytest.raises(ProgrammingError, match="transaction is open"):
        conn.autocommit = True
    conn.autocommit = False  # unchanged value is fine
    conn.commit()
    conn.autocommit = True
    assert conn.autocommit is True


def test_autocommit_must_be_a_bool():
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT)
    with pytest.raises(ProgrammingError, match="bool"):
        conn.autocommit = 0
    with pytest.raises(ProgrammingError, match="bool"):
        sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, autocommit="no")


def test_data_cloud_client_cannot_turn_autocommit_off():
    client = DataCloudQueryClient(tenant_endpoint="https://example.test", auth_token_getter=lambda: "token")
    conn = Connection(client=client)

    assert not isinstance(client, TransactionalQueryClient)
    with pytest.raises(NotSupportedError):
        conn.autocommit = False
    with pytest.raises(NotSupportedError):
        Connection(client=client, autocommit=False)
    assert conn.autocommit is True


@responses.activate
def test_connect_rejects_autocommit_off_for_data_cloud_before_any_request():
    with pytest.raises(NotSupportedError, match='auth_type="none"'):
        sfdc.connect(auth_type="cdp_token", cdp_token="token", tenant_endpoint="tenant.test", autocommit=False)
    with pytest.raises(NotSupportedError, match='auth_type="none"'):
        sfdc.connect(auth_type="username_password", username="u", password="p", client_id="c", autocommit=False)
    assert len(responses.calls) == 0


def test_local_client_is_transactional():
    assert isinstance(LocalClient(ENDPOINT), TransactionalQueryClient)


def test_autocommit_on_a_closed_connection_raises():
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT)
    conn.close()
    with pytest.raises(InterfaceError):
        conn.autocommit = False


# --- transaction() context manager ------------------------------------------


@responses.activate
def test_transaction_block_commits_and_restores_autocommit():
    _add_ok("s1")
    _add_ok("s1")
    _add_ok()
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT)

    with conn.transaction() as same:
        assert same is conn and conn.autocommit is False
        conn.cursor().execute("INSERT INTO t VALUES (1)")

    assert conn.autocommit is True
    assert _sent()[-1] == ("COMMIT", "s1", "s1", "true")


@responses.activate
def test_transaction_block_rolls_back_on_error_and_keeps_the_error():
    _add_ok("s1")
    _add_ok("s1")
    _add_failure("XX000", "internal error", http_status=500)  # must not replace the caller's error
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT)

    with pytest.raises(KeyError):
        with conn.transaction():
            conn.cursor().execute("INSERT INTO t VALUES (1)")
            raise KeyError("app failure")

    assert conn.autocommit is True
    assert _sent()[-1] == ("ROLLBACK", "s1", "s1", "true")


@responses.activate
def test_transaction_block_refuses_to_nest_in_an_open_transaction():
    _add_ok("s1")
    _add_ok("s1", rows=True)
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, autocommit=False)
    conn.cursor().execute("SELECT 1")

    with pytest.raises(ProgrammingError, match="already open"):
        with conn.transaction():
            pass
    assert conn.autocommit is False


# --- SQL guard --------------------------------------------------------------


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
def test_writable_client_rejects_transaction_control_sql(sql):
    with pytest.raises(ProgrammingError, match="commit\\(\\) and rollback\\(\\)"):
        check_sql_operation(sql, writable=True)
    check_sql_operation(sql)  # the read-only guard is unchanged: the server decides


@pytest.mark.parametrize("sql", ["INSERT INTO t VALUES (1)", "update t set n = 1", "CREATE TABLE t (n INT)"])
def test_writable_client_allows_dml_and_read_only_client_does_not(sql):
    check_sql_operation(sql, writable=True)
    with pytest.raises(NotSupportedError):
        check_sql_operation(sql)


@pytest.mark.parametrize("sql", ["SELECT 1", "WITH x AS (SELECT 1) SELECT * FROM x", "(SELECT 1)", "BEGINNING"])
def test_guard_matches_whole_first_words(sql):
    check_sql_operation(sql, writable=True)
    check_sql_operation(sql)


@responses.activate
def test_data_cloud_connection_still_rejects_dml_on_both_paths():
    client = DataCloudQueryClient(tenant_endpoint="https://example.test", auth_token_getter=lambda: "token")
    conn = Connection(client=client)

    with pytest.raises(NotSupportedError):
        conn.cursor().execute("INSERT INTO t VALUES (1)")
    with pytest.raises(NotSupportedError):
        conn.execute_arrow_query("DELETE FROM t")
    assert len(responses.calls) == 0
