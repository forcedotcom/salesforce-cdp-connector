#!/usr/bin/env python3
"""
Check a local Hyper's HTTP V3 transaction support, and the connector's use of it.

Start a hyperd with transactions enabled first (see hyperd.sh and README.md), then run
from the package root:

    uv run python -I scripts/local_transactions/check_transactions.py --container hyperd-txn-check

Wire checks (W*) send raw requests to /v3/query and pin down the server's session
protocol. Driver checks (D*) run the same flows through connect(auth_type="none", autocommit=False).
With --container, the server's query log shows which statements ran in one server
session. Write checks (X*, DX*) run only with --write-table.

Each result line starts with one of:
  PASS / FAIL   the expected behaviour holds / does not (any FAIL makes the exit status 1)
  GAP / FIXED   a known gap is still open / is gone
  INFO          observed behaviour that is not asserted
  SKIP          not run, with the reason
"""

from __future__ import annotations

import argparse
import json
import random
import re
import subprocess
import sys
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Tuple

import requests

JSON = "application/json"
ARROW = "application/vnd.apache.arrow.stream"
SESSION_SETTING = "v3_session_support"
ROUTING_HEADER = "x-hyperdb-query-id"
SERVER_LOG = "/tmp/hyperd.log"  # hyperd.sh starts hyperd with --log-dir=/tmp

_SAME = object()  # default for Wire.post(header=...): send the session token
_UUID_TAIL = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


# --- reporting ---------------------------------------------------------------------------


def describe(error: Optional[BaseException]) -> str:
    if error is None:
        return "no error"
    first_line = (str(error).splitlines() or [""])[0][:100]
    return f"{type(error).__name__} sqlstate={getattr(error, 'sqlstate', None)} {first_line!r}"


def abbrev(token: Optional[str]) -> str:
    return "-" if token is None else f"{token[:17]}…"


class Report:
    def __init__(self) -> None:
        self.counts: Dict[str, int] = {}

    def _emit(self, tag: str, cid: str, title: str, detail: str = "") -> None:
        self.counts[tag] = self.counts.get(tag, 0) + 1
        print(f"{tag:5} {cid:5} {title}" + (f"  [{detail}]" if detail else ""), flush=True)

    def section(self, title: str) -> None:
        print(f"\n== {title}", flush=True)

    def check(self, cid: str, title: str, ok: bool, detail: str = "") -> bool:
        self._emit("PASS" if ok else "FAIL", cid, title, detail)
        return ok

    def gap(self, cid: str, title: str, fixed: bool, detail: str = "") -> None:
        """Title states the wanted behaviour; GAP while it does not hold yet."""
        self._emit("FIXED" if fixed else "GAP", cid, title, detail)

    def info(self, cid: str, title: str, detail: str = "") -> None:
        self._emit("INFO", cid, title, detail)

    def skip(self, cid: str, title: str, why: str) -> None:
        self._emit("SKIP", cid, title, why)

    def run(self, cid: str, title: str, scenario: Callable[[], None]) -> None:
        """Run one scenario. An unexpected exception fails it instead of stopping the script."""
        try:
            scenario()
        except Exception as error:  # report it and go on with the next scenario
            self.check(cid, f"{title} (crashed)", False, describe(error))


# --- raw HTTP V3 client --------------------------------------------------------------------


@dataclass
class Reply:
    http: int
    status: Dict[str, Any]  # the x-hyperdb-status header
    body: Any  # parsed JSON body, or None
    size: int  # body bytes
    headers: Dict[str, str]  # all response headers

    @classmethod
    def of(cls, response: requests.Response) -> "Reply":
        try:
            status = json.loads(response.headers.get("x-hyperdb-status") or "{}")
        except ValueError:
            status = {}
        body = None
        if response.content and response.headers.get("Content-Type", "").startswith(JSON):
            try:
                body = response.json()
            except ValueError:
                pass
        return cls(
            response.status_code,
            status if isinstance(status, dict) else {},
            body,
            len(response.content),
            dict(response.headers),
        )

    @property
    def token(self) -> Optional[str]:
        return self.status.get("sessionToken")

    @property
    def query_id(self) -> Optional[str]:
        return self.status.get("queryId")

    @property
    def sqlstate(self) -> Optional[str]:
        return self.body.get("error") if isinstance(self.body, dict) else None

    @property
    def rows(self) -> Optional[list]:
        return self.body.get("data") if isinstance(self.body, dict) else None

    def short(self) -> str:
        parts = [f"HTTP {self.http}"]
        if self.sqlstate:
            parts.append(f"{self.sqlstate} {str(self.body.get('message', ''))[:70]!r}")
        if self.rows is not None:
            parts.append(f"rows={self.rows}")
        parts.append(f"token={abbrev(self.token)}")
        return " ".join(parts)


class Wire:
    """Sends statements to /v3/query the way the transaction protocol expects."""

    def __init__(self, base_url: str, databases: Optional[list], timeout: float) -> None:
        self.url = f"{base_url.rstrip('/')}/v3/query"
        self.databases = databases
        self.timeout = timeout
        self.http = requests.Session()

    def post(
        self,
        sql: str,
        *,
        token: Optional[str] = None,
        header: Any = _SAME,
        session_support: Optional[bool] = None,
        accept: str = JSON,
    ) -> Reply:
        """
        token goes in the sessionToken body field; header is the x-hyperdb-query-id value
        (the token by default, None to leave it out); session_support adds
        v3_session_support=true (by default whenever a token is sent).
        """
        body: Dict[str, Any] = {"sql": sql}
        if session_support is None:
            session_support = token is not None
        if session_support:
            body["settings"] = {SESSION_SETTING: "true"}
        if token is not None:
            body["sessionToken"] = token
        if self.databases:
            body["databases"] = self.databases
        headers = {"Content-Type": JSON, "Accept": accept}
        routing = token if header is _SAME else header
        if routing is not None:
            headers[ROUTING_HEADER] = routing
        return Reply.of(self.http.post(self.url, json=body, headers=headers, timeout=self.timeout))

    def begin(self) -> Optional[str]:
        return self.post("BEGIN", session_support=True).token

    def status(self, query_id: str) -> Reply:
        return Reply.of(self.http.get(f"{self.url}/{query_id}", headers={"Accept": JSON}, timeout=self.timeout))


def wait_ready(base_url: str, seconds: float) -> bool:
    deadline = time.monotonic() + seconds
    while True:
        try:
            requests.post(f"{base_url.rstrip('/')}/v3/query", json={"sql": "SELECT 1"}, timeout=3)
            return True
        except requests.RequestException:
            if time.monotonic() >= deadline:
                return False
            time.sleep(1)


# --- server log --------------------------------------------------------------------------


class ServerLog:
    """Reads the query log of the hyperd container to see which session ran each statement."""

    def __init__(self, container: str) -> None:
        self.container = container

    def queries(self) -> List[Tuple[str, str]]:
        """(session id, query text) for every query the server began, oldest first."""
        out = subprocess.run(
            ["docker", "exec", self.container, "cat", SERVER_LOG], capture_output=True, text=True, check=True
        ).stdout
        entries = []
        for line in out.splitlines():
            if '"query-begin"' not in line:
                continue
            try:
                record = json.loads(line)
            except ValueError:
                continue
            value = record.get("v")
            if record.get("k") == "query-begin" and isinstance(value, dict) and isinstance(value.get("query"), str):
                entries.append((str(record.get("sess")), " ".join(value["query"].split())))
        return entries

    def session_of(self, marker: str, done: Callable[[List[str]], bool], wait: float = 3.0) -> Tuple[int, List[str]]:
        """
        Number of sessions whose queries contain marker, and (when exactly one) all
        queries of that session. Polls until done(queries) holds or wait runs out,
        because the log is written asynchronously.
        """
        deadline = time.monotonic() + wait
        while True:
            entries = self.queries()
            sessions = {sess for sess, query in entries if marker in query}
            queries = [query for sess, query in entries if sess in sessions] if len(sessions) == 1 else []
            if (queries and done(queries)) or time.monotonic() >= deadline:
                return len(sessions), queries
            time.sleep(0.25)


def bracketed(marker: str, statements: int, end: str) -> Callable[[List[str]], bool]:
    """BEGIN, then `statements` queries containing marker, then `end`."""

    def holds(queries: List[str]) -> bool:
        return (
            len(queries) == statements + 2
            and queries[0] == "BEGIN"
            and queries[-1] == end
            and sum(marker in query for query in queries) == statements
        )

    return holds


def check_session(
    r: Report, log: Optional[ServerLog], cid: str, title: str, marker: str, statements: int, end: str
) -> None:
    if log is None:
        r.skip(cid, title, "needs --container")
        return
    expected = bracketed(marker, statements, end)
    count, queries = log.session_of(marker, expected)
    trail = " → ".join(query[:28] for query in queries)
    r.check(cid, title, count == 1 and expected(queries), f"{count} session(s): {trail}")


# --- wire checks -------------------------------------------------------------------------


def wire_checks(w: Wire, r: Report, run_id: str) -> None:
    r.section("Wire: Hyper HTTP V3 session protocol, raw requests")

    def w1() -> None:
        reply = w.post("SELECT 1")
        r.check(
            "W1",
            "autocommit SELECT runs and returns no session token",
            reply.http == 200 and not reply.token,
            reply.short(),
        )

    def w2() -> None:
        reply = w.post("BEGIN")
        r.info("W2", "BEGIN without v3_session_support", reply.short())

    r.run("W1", "autocommit SELECT", w1)
    r.run("W2", "BEGIN without v3_session_support", w2)

    begin = w.post("BEGIN", session_support=True)
    token = begin.token
    if not r.check(
        "W3",
        "BEGIN with v3_session_support=true returns a session token",
        begin.http == 200 and isinstance(token, str) and bool(token),
        begin.short(),
    ):
        r.skip("W4+", "remaining wire checks", "no session token")
        return

    def w4() -> None:
        reply = w.post("SELECT 42 AS w4", token=token)
        r.check(
            "W4",
            "statement with the token in body and routing header runs",
            reply.http == 200 and reply.rows == [[42]],
            reply.short(),
        )
        r.check("W4b", "its final status carries the session token", bool(reply.token), reply.short())
        if reply.token and reply.token != token:
            r.info("W4c", "the server replaced the token", f"{abbrev(token)} → {abbrev(reply.token)}")
        rollback = w.post("ROLLBACK", token=reply.token or token)
        r.check(
            "W4d",
            "ROLLBACK succeeds and its status carries no token",
            rollback.http == 200 and not rollback.token,
            rollback.short(),
        )

    def rejected(cid: str, title: str, sqlstate: str, **post: Any) -> None:
        txn = w.begin()
        reply = w.post("SELECT 1", token=txn, **post)
        r.check(cid, title, reply.http != 200 and reply.sqlstate == sqlstate, reply.short())
        w.post("ROLLBACK", token=txn)

    def w8() -> None:
        txn = w.begin()
        failed = w.post(f"SELECT * FROM missing_{run_id}", token=txn)
        r.check(
            "W8",
            "failing statement in a transaction returns its SQLSTATE (42P01)",
            failed.sqlstate == "42P01",
            failed.short(),
        )
        after = w.post("SELECT 1", token=txn)
        r.check(
            "W8b", "next statement is refused: transaction aborted (25P02)", after.sqlstate == "25P02", after.short()
        )
        rollback = w.post("ROLLBACK", token=txn)
        r.check(
            "W8c",
            "ROLLBACK of the aborted transaction succeeds, no token",
            rollback.http == 200 and not rollback.token,
            rollback.short(),
        )

    def w9() -> None:
        txn = w.begin()
        commit = w.post("COMMIT", token=txn)
        r.check(
            "W9",
            "COMMIT succeeds and its status carries no token",
            commit.http == 200 and not commit.token,
            commit.short(),
        )
        reuse = w.post("SELECT 1", token=txn)
        r.check("W9b", "reusing the token after COMMIT fails (08003)", reuse.sqlstate == "08003", reuse.short())

    def w10() -> None:
        unknown = _UUID_TAIL.sub(str(uuid.uuid4()), token) if _UUID_TAIL.search(token) else token + "0"
        reply = w.post("SELECT 1", token=unknown)
        r.check("W10", "an unknown token fails (08003)", reply.sqlstate == "08003", reply.short())

    def w11() -> None:
        txn = w.begin()
        w.post(f"SELECT * FROM missing_{run_id}", token=txn)
        commit = w.post("COMMIT", token=txn)
        r.info("W11", "COMMIT of an aborted transaction (the driver rolls back instead)", commit.short())

    def w12() -> None:
        # Error codes do not reach the driver. Observed so far:
        #
        # - The driver reads a failure from the "error" object of x-hyperdb-status
        #   ({"error": SQLSTATE, "message": ..., "details": ...}) and never reads the body.
        #   It asks for Arrow on every query.
        # - hyperd never puts that object in the header. On every error x-hyperdb-status is
        #   {"queryId": null, "completionStatus": "ERROR", ...} with all other fields null,
        #   whatever the Accept. No other header names the error: an error response has
        #   only Server, Content-Type, Content-Length and x-hyperdb-status.
        # - The SQLSTATE and message are only in the body, and only with
        #   Accept: application/json. With an Arrow Accept the body is empty
        #   (Content-Length: 0).
        #
        # This held for 42P01, 25P02, 08003, 22023 (all HTTP 400) and 0A000 (HTTP 501). It
        # also held for a 22012 raised at row 900,000 of 1,000,000: the server finishes
        # the query before it answers, so an error never arrives part way through a stream.
        #
        # So the driver gets only the HTTP status. It raises SQLSTATE HY000 and picks the
        # class from the status (400 → ProgrammingError). D4b and D9b are GAPs for this
        # reason. A lost transaction (08003) then cannot be told apart from bad SQL.
        sql = f"SELECT * FROM missing_{run_id}"
        arrow = w.post(sql, accept=ARROW)
        named = sorted(name for name, value in arrow.headers.items() if "42P01" in value)
        r.gap(
            "W12",
            "an error answered with an Arrow Accept carries its SQLSTATE (42P01), in a header or the body",
            bool(named) or arrow.size > 0,
            f"HTTP {arrow.http}, {arrow.size} body bytes, headers: {', '.join(sorted(arrow.headers))}",
        )
        plain = w.post(sql)
        error = plain.status.get("error")
        r.gap(
            "W12b",
            "x-hyperdb-status carries the error object the driver reads",
            isinstance(error, dict) and error.get("error") == "42P01",
            f"status={json.dumps(plain.status)[:70]}; JSON body: {plain.short()}",
        )

    def w13() -> None:
        query_id = w.post("SELECT 1").query_id
        if not query_id:
            r.skip("W13", "GET /v3/query/{id} status polling", "no query id in the status")
            return
        reply = w.status(query_id)
        r.gap("W13", "GET /v3/query/{id} status polling is implemented", reply.http == 200, reply.short())

    r.run("W4", "token in body and header", w4)
    r.run(
        "W5",
        "routing header missing",
        lambda: rejected("W5", "token without the routing header is rejected (22023)", "22023", header=None),
    )
    r.run(
        "W6",
        "routing header mismatched",
        lambda: rejected("W6", "routing header other than the token is rejected (22023)", "22023", header="other"),
    )
    r.run(
        "W7",
        "token without session support",
        lambda: rejected("W7", "token without v3_session_support is rejected (0A000)", "0A000", session_support=False),
    )
    r.run("W8", "failure inside a transaction", w8)
    r.run("W9", "COMMIT ends the transaction", w9)
    r.run("W10", "unknown token", w10)
    r.run("W11", "COMMIT of an aborted transaction", w11)
    r.run("W12", "errors with Arrow Accept", w12)
    r.run("W13", "status polling", w13)


def wire_writes(w: Wire, r: Report, table: str, column: str) -> None:
    r.section(f"Wire: writes to {table}")

    def count(value: int, token: Optional[str] = None) -> Optional[int]:
        rows = w.post(f"SELECT count(*) FROM {table} WHERE {column} = {value}", token=token).rows
        return rows[0][0] if rows else None

    def x1() -> None:
        value = random.randint(10**8, 10**9)
        txn = w.begin()
        insert = w.post(f"INSERT INTO {table} ({column}) VALUES ({value})", token=txn)
        if not r.check("X1", "INSERT inside a transaction succeeds", insert.http == 200, insert.short()):
            w.post("ROLLBACK", token=txn)
            return
        r.info("X1b", "the transaction sees its own insert (depends on the storage)", f"count={count(value, txn)}")
        r.check("X1c", "other requests do not see it before commit", count(value) == 0, f"count={count(value)}")
        rollback = w.post("ROLLBACK", token=txn)
        r.check("X1d", "ROLLBACK succeeds", rollback.http == 200 and not rollback.token, rollback.short())
        r.check("X1e", "the rolled-back insert is gone", count(value) == 0, f"count={count(value)}")

    def x2() -> None:
        value = random.randint(10**8, 10**9)
        txn = w.begin()
        w.post(f"INSERT INTO {table} ({column}) VALUES ({value})", token=txn)
        commit = w.post("COMMIT", token=txn)
        r.check("X2", "COMMIT succeeds", commit.http == 200 and not commit.token, commit.short())
        r.check("X2b", "the committed insert is visible to other requests", count(value) == 1, f"count={count(value)}")
        w.post(f"DELETE FROM {table} WHERE {column} = {value}")

    r.run("X1", "insert and roll back", x1)
    r.run("X2", "insert and commit", x2)


# --- driver checks -----------------------------------------------------------------------


def raises(action: Callable[[], Any]) -> Optional[BaseException]:
    try:
        action()
    except Exception as error:  # the caller checks the type
        return error
    return None


def driver_checks(
    url: str,
    databases: Optional[list],
    r: Report,
    run_id: str,
    log: Optional[ServerLog],
    restart: Optional[Callable[[], None]],
    write: Optional[Tuple[str, str]],
) -> None:
    import salesforce_datacloud_connector as sfdc
    from salesforce_datacloud_connector.exceptions import InternalError, OperationalError, ProgrammingError

    r.section('Driver: connect(auth_type="none") transactions')

    def connect(autocommit: bool = True) -> Any:
        return sfdc.connect(auth_type="none", tenant_endpoint=url, autocommit=autocommit, databases=databases)

    def rows(cursor: Any, sql: str) -> list:
        cursor.execute(sql)
        return cursor.fetchall()

    def arrow_rows(conn: Any, sql: str) -> int:
        with conn.execute_arrow_query(sql) as batches:
            return sum(len(batch) for batch in batches)

    def d1() -> None:
        conn = connect()
        r.check("D1", "autocommit (default) SELECT", rows(conn.cursor(), "SELECT 1 AS d1") == [(1,)])
        conn.close()

    def d2() -> None:
        marker = f"d2_{run_id}"
        conn = connect(autocommit=False)
        cursor = conn.cursor()
        first = rows(cursor, f"SELECT 1 AS {marker}_a UNION ALL SELECT 2")
        arrow = arrow_rows(conn, f"SELECT 7 AS {marker}_b")
        second = rows(conn.cursor(), f"SELECT 8 AS {marker}_c")
        conn.commit()
        r.check(
            "D2",
            "cursor, Arrow and a second cursor in one transaction, then commit()",
            first == [(1,), (2,)] and arrow == 1 and second == [(8,)],
            f"{first} {arrow} {second}",
        )
        check_session(r, log, "D2s", "server ran them in one session: BEGIN … COMMIT", marker, 3, "COMMIT")
        conn.close()

    def d3() -> None:
        marker = f"d3_{run_id}"
        conn = connect(autocommit=False)
        rows(conn.cursor(), f"SELECT 9 AS {marker}")
        r.check("D3", "rollback()", raises(conn.rollback) is None)
        check_session(r, log, "D3s", "server ran BEGIN, the SELECT, ROLLBACK in one session", marker, 1, "ROLLBACK")
        conn.close()

    def d4() -> None:
        marker = f"missing_d4_{run_id}"
        conn = connect(autocommit=False)
        cursor = conn.cursor()
        failed = raises(lambda: rows(cursor, f"SELECT * FROM {marker}"))
        r.check("D4", "a failing statement raises", failed is not None, describe(failed))
        # GAP while the server leaves the error out of x-hyperdb-status (see W12).
        r.gap(
            "D4b",
            "its SQLSTATE reaches the caller (42P01)",
            getattr(failed, "sqlstate", None) == "42P01",
            describe(failed),
        )
        refused = raises(lambda: rows(cursor, "SELECT 1"))
        r.check(
            "D4c",
            "the next statement is refused with InternalError 25P02",
            isinstance(refused, InternalError) and refused.sqlstate == "25P02",
            describe(refused),
        )
        commit = raises(conn.commit)
        r.check(
            "D4d",
            "commit() rolls back and raises OperationalError 40000",
            isinstance(commit, OperationalError) and commit.sqlstate == "40000",
            describe(commit),
        )
        check_session(r, log, "D4s", "server got BEGIN, the failing SELECT, ROLLBACK", marker, 1, "ROLLBACK")
        after = rows(cursor, f"SELECT 11 AS d4_{run_id}")
        r.check("D4e", "the next statement opens a new transaction", after == [(11,)], str(after))
        conn.rollback()
        conn.close()

    def d5() -> None:
        conn = connect(autocommit=False)
        cursor = conn.cursor()
        for sql in ("BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT s"):
            error = raises(lambda: cursor.execute(sql))
            r.check(
                "D5", f"{sql!r} as SQL raises ProgrammingError", isinstance(error, ProgrammingError), describe(error)
            )
        conn.close()

    def d6() -> None:
        marker = f"d6_{run_id}"
        conn = connect()
        with conn.transaction():
            result = rows(conn.cursor(), f"SELECT 14 AS {marker}_ok")
        r.check("D6", "transaction() commits and restores autocommit", result == [(14,)] and conn.autocommit is True)
        check_session(r, log, "D6s", "server ran BEGIN, the SELECT, COMMIT", f"{marker}_ok", 1, "COMMIT")

        class Boom(Exception):
            pass

        def failing_block() -> None:
            with conn.transaction():
                rows(conn.cursor(), f"SELECT 15 AS {marker}_boom")
                raise Boom

        error = raises(failing_block)
        r.check("D6b", "transaction() rolls back when the block raises", isinstance(error, Boom), describe(error))
        check_session(r, log, "D6c", "server ran BEGIN, the SELECT, ROLLBACK", f"{marker}_boom", 1, "ROLLBACK")
        conn.close()

    def d7() -> None:
        marker = f"d7_{run_id}"
        conn = connect(autocommit=False)
        results: Dict[int, Any] = {}

        def work(i: int) -> None:
            try:
                results[i] = rows(conn.cursor(), f"SELECT {i} AS {marker}_{i}")
            except Exception as error:  # reported below
                results[i] = error

        threads = [threading.Thread(target=work, args=(i,)) for i in range(3)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        conn.commit()
        r.check(
            "D7", "three threads share one transaction", all(results.get(i) == [(i,)] for i in range(3)), str(results)
        )
        check_session(r, log, "D7s", "server ran all three in one session", marker, 3, "COMMIT")
        conn.close()

    def d8() -> None:
        marker = f"d8_{run_id}"
        conn = connect(autocommit=False)
        rows(conn.cursor(), f"SELECT 16 AS {marker}")
        r.check("D8", "close() with an open transaction", raises(conn.close) is None)
        check_session(r, log, "D8s", "server got ROLLBACK from close()", marker, 1, "ROLLBACK")

    def d9() -> None:
        assert restart is not None
        conn = connect(autocommit=False)
        cursor = conn.cursor()
        rows(cursor, "SELECT 17")
        restart()
        failed = raises(lambda: rows(cursor, "SELECT 18"))
        r.check(
            "D9", "after a server restart the transaction's next statement fails", failed is not None, describe(failed)
        )
        # The server answers 08003, but the driver sees only HTTP 400 (see W12).
        r.gap(
            "D9b",
            "...with OperationalError 08003 (the transaction does not exist)",
            isinstance(failed, OperationalError) and getattr(failed, "sqlstate", None) == "08003",
            describe(failed),
        )
        r.info("D9c", "rollback() of the lost transaction", describe(raises(conn.rollback)))
        after = raises(lambda: rows(cursor, "SELECT 19"))
        r.check("D9d", "the next statement opens a new transaction", after is None, describe(after))
        conn.rollback()
        conn.close()

    r.run("D1", "autocommit", d1)
    r.run("D2", "one transaction", d2)
    r.run("D3", "rollback", d3)
    r.run("D4", "failure inside a transaction", d4)
    r.run("D5", "transaction control as SQL", d5)
    r.run("D6", "transaction()", d6)
    r.run("D7", "threads", d7)
    r.run("D8", "close()", d8)
    if restart is None:
        r.skip("D9", "server restart mid-transaction", "needs --container and --restart")
    else:
        r.run("D9", "server restart mid-transaction", d9)

    if write is None:
        return
    table, column = write
    r.section(f"Driver: writes to {table}")

    def count(value: int) -> int:
        conn = connect()
        try:
            return rows(conn.cursor(), f"SELECT count(*) FROM {table} WHERE {column} = {value}")[0][0]
        finally:
            conn.close()

    def dx1() -> None:
        value = random.randint(10**8, 10**9)
        conn = connect(autocommit=False)
        cursor = conn.cursor()
        cursor.execute(f"INSERT INTO {table} ({column}) VALUES ({value})")
        r.check("DX1", "INSERT in a transaction; rowcount is -1", cursor.rowcount == -1, f"rowcount={cursor.rowcount}")
        r.check("DX1b", "not visible to another connection before commit", count(value) == 0)
        conn.commit()
        r.check("DX1c", "visible to another connection after commit()", count(value) == 1)
        cursor.execute(f"DELETE FROM {table} WHERE {column} = {value}")
        conn.commit()
        conn.close()

    def dx2() -> None:
        value = random.randint(10**8, 10**9)
        conn = connect(autocommit=False)
        conn.cursor().execute(f"INSERT INTO {table} ({column}) VALUES ({value})")
        conn.rollback()
        r.check("DX2", "rollback() discards the insert", count(value) == 0)
        conn.close()

    r.run("DX1", "insert and commit", dx1)
    r.run("DX2", "insert and roll back", dx2)


# --- main --------------------------------------------------------------------------------


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--url", default="http://127.0.0.1:7485", help="hyperd base URL (default %(default)s)")
    parser.add_argument("--only", choices=("all", "wire", "driver"), default="all")
    parser.add_argument("--container", help="hyperd container name; enables the server-log session checks")
    parser.add_argument("--restart", action="store_true", help="also restart the container mid-transaction")
    parser.add_argument(
        "--databases",
        type=json.loads,
        help='JSON list for the request databases field, e.g. \'[{"path": "/data/x.hyper", "alias": "x"}]\'',
    )
    parser.add_argument("--write-table", help="table with an INT column for the write checks; rows are cleaned up")
    parser.add_argument("--write-column", default="x", help="the INT column of --write-table (default %(default)s)")
    parser.add_argument("--timeout", type=float, default=30.0, help="per-request timeout in seconds")
    args = parser.parse_args(argv)
    if args.restart and not args.container:
        parser.error("--restart needs --container")

    if not wait_ready(args.url, 10):
        print(f"no hyperd answering at {args.url}; start one with hyperd.sh start IMAGE", file=sys.stderr)
        return 2

    run_id = uuid.uuid4().hex[:8]
    print(f"hyperd at {args.url}, run {run_id}")
    report = Report()
    log = ServerLog(args.container) if args.container else None

    def restart() -> None:
        subprocess.run(["docker", "restart", args.container], capture_output=True, check=True)
        if not wait_ready(args.url, 90):
            raise RuntimeError("hyperd did not come back after the restart")

    if args.only in ("all", "wire"):
        wire = Wire(args.url, args.databases, args.timeout)
        wire_checks(wire, report, run_id)
        if args.write_table:
            wire_writes(wire, report, args.write_table, args.write_column)
    if args.only in ("all", "driver"):
        driver_checks(
            args.url,
            args.databases,
            report,
            run_id,
            log,
            restart if args.restart else None,
            (args.write_table, args.write_column) if args.write_table else None,
        )

    print("\n" + ", ".join(f"{count} {tag}" for tag, count in sorted(report.counts.items())))
    return 1 if report.counts.get("FAIL") else 0


if __name__ == "__main__":
    sys.exit(main())
