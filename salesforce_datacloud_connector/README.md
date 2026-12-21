# Salesforce Data Cloud Python Connector

[![codecov](https://codecov.io/gh/forcedotcom/salesforce-cdp-connector/graph/badge.svg?token=R29XGIEGVZ)](https://codecov.io/gh/forcedotcom/salesforce-cdp-connector)

The official Salesforce Data Cloud Python connector — a DB-API 2.0 compliant
driver for querying Salesforce Data Cloud using the Query API. Designed for
use from Jupyter notebooks, pandas pipelines, ETL scripts, and any other
Python data tooling.

This package (`salesforce-datacloud-connector`) supersedes the
`salesforce-cdp-connector` package. New projects should adopt this package;
existing `salesforce-cdp-connector` users should plan to migrate.

**Current version:** `2.0.0b2` (beta 2, off-core Query v3 migration)

[![Python Version](https://img.shields.io/badge/python-3.8+-blue.svg)](https://www.python.org/downloads/)
[![License](https://img.shields.io/badge/license-BSD--3--Clause-green.svg)](../LICENSE.txt)

## Important: this is a beta release

`salesforce-datacloud-connector` is currently published as **version 2.0.0b2
(beta 2)** on PyPI. This release replatforms query execution onto the off-core
Query v3 REST API. The public DB-API 2.0 surface is stable, but the package is
still in beta to allow for adjustments based on field feedback.

- Install with the `--pre` flag — pip will not pick up pre-releases otherwise:

  ```bash
  pip install --pre salesforce-datacloud-connector
  ```

- **Pin your version explicitly** in production code and your dependency
  manifests:

  ```text
  salesforce-datacloud-connector==2.0.0b2
  ```

  This protects you from accidental upgrades to a later beta or release
  candidate that may include breaking changes.

## Features

- **DB-API 2.0 compliant** — standard Python database interface.
- **Five auth flows** — JWT Bearer Token, Refresh Token, Client Credentials, Username/Password, and Salesforce CLI (local/dev).
- **Pandas integration** — works with `pandas.read_sql()` and
  `cursor.fetch_df()` (under the `[pandas]` extra).
- **Notebook-ready** — interactive exploration and visualization in Jupyter.
- **Parameterized queries** — safe SQL execution with named parameters
  (`:param`).
- **Efficient pagination** — chunked, low-memory fetching for large result
  sets.
- **Type conversion** — Data Cloud types map to native Python types (`str`,
  `int`, `Decimal`, `float`, `bool`, `datetime.date`, `datetime.datetime`).
- **Comprehensive error hierarchy** — full DB-API 2.0 exception tree.

## Installation

```bash
# Basic installation (always include --pre during the beta)
pip install --pre salesforce-datacloud-connector

# With pandas + pyarrow support (recommended for analytics use)
pip install --pre "salesforce-datacloud-connector[pandas]"
```

### Requirements

- Python 3.8 or newer.
- `requests >= 2.31.0`
- `cryptography >= 41.0.0`
- `pyjwt >= 2.8.0`
- `python-dateutil >= 2.8.0`

Optional (under `[pandas]` extra):

- `pandas >= 2.0.0`
- `pyarrow >= 14.0.0`

## Quickstart

The connector uses OAuth for authentication. **JWT bearer token** is the
recommended flow for production and demo environments:

```python
import salesforce_datacloud_connector as sfdc

# Read private key from file (PEM format)
with open("private_key.pem", "r") as f:
    private_key = f.read()

conn = sfdc.connect(
    login_url="https://login.salesforce.com",
    auth_type="jwt",
    username="your_user@example.com",
    client_id="YOUR_CONNECTED_APP_CLIENT_ID",
    jwt_private_key=private_key,
)

cursor = conn.cursor()
cursor.execute("SELECT COUNT(*) FROM Account")
(count,) = cursor.fetchone()
print(f"Total accounts: {count}")

cursor.close()
conn.close()
```

The connector also supports context managers — both the connection and the cursor
close cleanly when their `with` blocks exit:

```python
import salesforce_datacloud_connector as sfdc

with sfdc.connect(...) as conn:
    with conn.cursor() as cursor:
        cursor.execute("SELECT COUNT(*) FROM Account")
        (count,) = cursor.fetchone()
        print(f"Total accounts: {count}")
```

## Arrow batch queries

For columnar consumers, `Connection.execute_arrow_query()` returns an
`ArrowBatchReader` instead of materializing Python rows:

```python
with conn.execute_arrow_query("SELECT :value AS value", {"value": 7}) as results:
    for batch in results:
        # A nanoarrow struct Array: one record batch, with Arrow types intact.
        consume_arrow_batch(batch)
```

The batches implement the Arrow C Data interface. For example, optional
PyArrow consumers can import a batch with `pyarrow.array(batch)` without
converting its values to Python objects. Retained batches remain valid after
the reader or connection closes. Use the reader's context manager when
stopping early to release unread buffers.

The call waits for query completion; iteration fetches all remaining pages.
Each HTTP response is buffered and decoded as Arrow IPC before its batches
are yielded. This API does not incrementally stream a response from the
network. `Cursor.fetchall()` continues to return Python tuples for DB-API
callers. Named parameters and query settings work with both APIs.

Call `results.cancel()` (for example from a timeout thread) to stop the query on the
server and close the reader. A `__next__` call in progress on another thread then raises
`OperationalError`. The cancel request uses the `contextvars` context captured when the
reader was created.

## Local endpoints

`connect(auth_type="none", ...)` talks to a `/v3/query` endpoint you run yourself (for example a local
Hyper or Query Service) that trusts request context headers instead of a bearer token.
The connector does not decide which headers a deployment needs; you pass them:

```python
conn = sfdc.connect(
    auth_type="none",
    tenant_endpoint="http://localhost:8080",
    headers={"ctx-tenant-id": "a360/<env>/<uuid>", "ctx-user-id": "tester"},
)
```

- `headers` is a mapping sent with every request, or a callable returning a mapping that
  is invoked for every request. Use the callable for values that change per query, backed
  by a `contextvars.ContextVar` that your request middleware sets, to propagate the acting
  user or trace ids. Errors raised by the callable surface as `InterfaceError`.
- They override the connector's defaults. `Accept`, `Content-Type` and `x-hyperdb-query-id`
  (which routes transactional requests) cannot be overridden.
- These headers assert identity, so only point the client at an endpoint you control.
  A warning is issued for a non-loopback `http://` URL.

### Writes and transactions

A local endpoint accepts DML/DDL. With the default `autocommit=True`, each statement commits
on its own and nothing changes on the wire. Turn autocommit off to group statements into one
server-side transaction:

```python
conn = sfdc.connect(auth_type="none", tenant_endpoint="http://localhost:8080", autocommit=False)
cur = conn.cursor()
cur.execute("INSERT INTO t VALUES (1)")        # first statement opens the transaction
cur.execute("UPDATE u SET n = n + 1")
with conn.execute_arrow_query("SELECT * FROM t") as results:  # runs in the same transaction
    ...
conn.commit()                                  # or conn.rollback()
```

Or scope one transaction with `with conn.transaction(): ...`, which commits when the block
ends, rolls back if it raises, and restores `autocommit`.

- Every cursor and `execute_arrow_query()` call of the connection share its transaction. Its
  statements run one at a time: each waits until the previous one completed, also across
  threads.
- Whether a statement sees the transaction's own uncommitted writes depends on the storage:
  Iceberg tables do not support it yet.
- `cursor.rowcount` is `-1` for DML/DDL. The server reports result rows, not rows affected.
- After a statement fails, the driver refuses further statements (`InternalError`, SQLSTATE
  `25P02`) until `rollback()`. `commit()` then rolls back and raises `OperationalError`
  (SQLSTATE `40000`).
- A commit rejected for a write conflict raises `OperationalError` (SQLSTATE `40001`): rerun
  the whole transaction. A commit that got no response raises `OperationalError` (SQLSTATE
  `08007`) because its outcome is unknown. Commits are never retried.
- `close()` and `with conn:` (which closes) roll back an open transaction. If a statement is
  still running on another thread after a few seconds, `close()` leaves the transaction to
  expire on the server instead.
- Use `autocommit`, `commit()` and `rollback()` rather than `BEGIN`/`COMMIT`/`ROLLBACK`/
  `SAVEPOINT` SQL, which raises `ProgrammingError`.
- Data Cloud connections (every other `auth_type`) stay read-only and `autocommit` must stay
  `True` (passing or setting `False` raises `NotSupportedError`).

This needs a Hyper with transaction support enabled. The driver sends `BEGIN`, `COMMIT` and
`ROLLBACK` as statements to `/v3/query` with the query setting `v3_session_support=true`. The
server returns a session token with each statement's final status. The driver sends the latest
token with the next statement, as the `sessionToken` body field and in the `x-hyperdb-query-id`
header that routes it to the node holding the transaction. A final status without a token means
the server ended the transaction, and the next statement opens a new one. Polling, fetching and
cancelling use the query id only. The body field and header are provisional until Hyper's HTTP
API defines them.

## Authentication

The connector ships five auth flows, all driven through `sfdc.connect(...)`
via the `auth_type` keyword.

### JWT Bearer Token (recommended)

JWT bearer token is the recommended flow for production services and demos.
It requires a connected app configured with a certificate and the `api`,
`cdpquery`, and `refresh_token offline_access` scopes.

```python
import salesforce_datacloud_connector as sfdc

with open("private_key.pem", "r") as f:
    private_key = f.read()

conn = sfdc.connect(
    login_url="https://login.salesforce.com",
    auth_type="jwt",
    username="user@example.com",
    client_id="your_connected_app_client_id",
    jwt_private_key=private_key,
)
```

**Setup:**
1. Create a connected app in Salesforce Setup → App Manager
2. Enable OAuth Settings, configure callback URL, add `api`, `cdpquery`, `refresh_token offline_access` scopes
3. Enable "Use digital signatures" and upload a certificate (self-signed is fine for dev)
4. Extract the private key to a PEM file: `openssl pkcs12 -in cert.p12 -nocerts -nodes -out private_key.pem`

### Refresh Token (recommended for long-running services)

```python
import os

import salesforce_datacloud_connector as sfdc

conn = sfdc.connect(
    login_url=os.environ["SFDC_LOGIN_URL"],
    auth_type="refresh_token",
    client_id=os.environ["SFDC_CLIENT_ID"],
    client_secret=os.environ["SFDC_CLIENT_SECRET"],
    refresh_token=os.environ["SFDC_REFRESH_TOKEN"],
)
```

### Client Credentials

Client Credentials is a server-to-server flow with no user context — the
connected app itself is the principal. It requires only a client ID and
secret, and the connected app must be configured to allow the client
credentials flow.

```python
import os

import salesforce_datacloud_connector as sfdc

conn = sfdc.connect(
    login_url="https://login.salesforce.com",
    auth_type="client_credentials",
    client_id=os.environ["SFDC_CLIENT_ID"],
    client_secret=os.environ["SFDC_CLIENT_SECRET"],
)
```

### Salesforce CLI (recommended for local/dev)

The `sf_cli` flow reuses whatever org the [Salesforce CLI](https://developer.salesforce.com/tools/salesforcecli)
is already authenticated against — no connected app, client secret, or JWT
key required. It's the fastest way to point the connector at an org during
local development:

```bash
sf org login web --alias my-org --scopes "api cdpquery refresh_token offline_access"
```

The `--scopes` flag matters: without it, the CLI's session may not carry the
`cdpquery` scope, and the Data Cloud token exchange fails with
`invalid_scope`. If it does, re-run `sf org login web` with `--scopes` as
shown above (add `--instance-url` for sandboxes or non-default pods).

```python
import salesforce_datacloud_connector as sfdc

conn = sfdc.connect(
    auth_type="sf_cli",
    target_org="my-org",  # alias or username; omit to use the CLI's default org
)
```

Each call to `sfdc.connect(...)` shells out to `sf org display` and
`sf org auth show-access-token` to fetch a fresh token — the CLI handles its
own token refresh, so there's nothing to configure or rotate. Requires the
`sf` executable to be on `PATH`.

### Pre-minted Data Cloud token

If another service already minted a Data Cloud (CDP) access token, pass it
directly together with the tenant endpoint. OAuth login and the token exchange
are skipped (mirrors the JDBC driver's `cdpToken` / `tenantUrl` properties):

```python
conn = sfdc.connect(
    auth_type="cdp_token",
    cdp_token=cdp_jwt,
    tenant_endpoint="tenant.c360a.salesforce.com",
    dataspace="default",
)
```

The token must be a JWT with an `exp` claim; `connect()` raises immediately if
it is malformed or already expired. **It cannot be refreshed**: once it
expires, queries fail with an error and you must create a new connection with
a fresh token.

### Username/Password (deprecated)

Username/password authentication is **deprecated** and will be removed in a
future release. Use JWT bearer token or refresh token flows instead.

```python
import salesforce_datacloud_connector as sfdc

conn = sfdc.connect(
    login_url="https://login.salesforce.com",
    auth_type="username_password",
    username="user@example.com",
    password="your_password",
    client_id="your_connected_app_client_id",
    client_secret="your_connected_app_client_secret",
)
```

### Credential hygiene

Never hardcode credentials in source. Load them from environment variables
(local development) or your platform's secret manager (production). Rotate
credentials regularly and avoid using production credentials for development.

## Usage

### Parameterized queries

```python
cursor.execute(
    """
    SELECT Id, Name, Email
    FROM Contact
    WHERE Status = :status AND CreatedDate > :min_date
    LIMIT :limit
    """,
    {
        "status": "Active",
        "min_date": "2024-01-01",
        "limit": 100,
    },
)
```

A Python `None` binds as SQL `NULL` and compares correctly against a column of any type
(`WHERE id = :id`, `IS NOT DISTINCT FROM :id`). It is sent with type `varchar`, so in arithmetic
or in an `IN` / `ANY` list over a non-text column, cast it yourself: `x + :v::bigint`,
`d IN (:v::date)`. Lists bind as arrays and need elements of one kind.

### Pandas integration

```python
import pandas as pd
import salesforce_datacloud_connector as sfdc

conn = sfdc.connect(...)

# Method 1 — pandas.read_sql
df = pd.read_sql("SELECT * FROM Account LIMIT 1000", conn)

# Method 2 — cursor.fetch_df
cursor = conn.cursor()
cursor.execute("SELECT Id, Name, Industry FROM Account")
df = cursor.fetch_df()

print(df.describe())
print(df.groupby("Industry").size())
```

`cursor.fetch_df()` lazily imports `pandas`. Calling it without the `[pandas]`
extra installed raises `ImportError` with installation guidance.

### Fetch methods

```python
row = cursor.fetchone()       # one row
rows = cursor.fetchmany(100)  # multiple rows
all_rows = cursor.fetchall()  # all remaining rows

for row in cursor:            # iteration
    process(row)
```

### Configuration: dataspace and workload

```python
conn = sfdc.connect(
    ...,
    dataspace="custom_dataspace",  # optional; defaults to the org default
    workload="my_application",     # optional; surfaced in observability
)
```

### Query settings

Connection-wide defaults, applied to every query on the connection:

```python
conn = sfdc.connect(
    ...,
    query_settings={"time_zone": "UTC"},
)
```

Per-call settings, merged over the connection-level defaults (per-call wins on
key collision):

```python
cursor.execute("SELECT ...", settings={"time_zone": "America/Los_Angeles"})
```

See the [Hyper connection settings reference](https://tableau.github.io/hyper-db/docs/hyper-api/connection#connection-settings)
for available keys. Values must be strings.

### Request timeout

Every HTTP call the connection makes (login, token exchange, query submission,
status polls, row fetches) uses one timeout, 300 seconds (5 minutes) by default.
The server can hold the query request for about a minute before answering, so
keep the value well above that. Raise it for slow networks or very large
results:

```python
conn = sfdc.connect(
    ...,
    timeout=600,  # seconds
)
```

A timeout raises `OperationalError`. The query submission is never retried
automatically, because each attempt would start another query on the server;
idempotent calls (token requests, status polls, row fetches) are retried.

### Cursor array size

```python
cursor = conn.cursor()
cursor.arraysize = 1000  # default fetch size for fetchmany()
```

### Type mapping

| Data Cloud type | Python type | Notes |
|---|---|---|
| Varchar | `str` | |
| Numeric | `int`, `Decimal` | `int` when scale is 0; `Decimal` otherwise |
| Integer, BigInt | `int` | |
| Float, Double | `float` | |
| Boolean | `bool` | |
| Date | `datetime.date` | |
| TimestampTZ | `datetime.datetime` | timezone-aware |

## API reference

### DB-API 2.0 surface

This connector follows
[PEP 249 — Python Database API Specification v2.0](https://peps.python.org/pep-0249/).

- **API level:** `2.0`
- **Thread safety:** `1` (threads may share the module, but not connections)
- **Parameter style:** `named` (`:param`)

#### Connection

- `cursor()` — create a new cursor.
- `close()` — close the connection.
- `autocommit` — `True` by default; `False` needs a client with transaction support (see
  [Writes and transactions](#writes-and-transactions)).
- `commit()` / `rollback()` — end the open transaction; no-ops while autocommit is on.
- `transaction()` — context manager that runs a block in one transaction.

#### Cursor

- `execute(operation, parameters=None)` — execute a query.
- `executemany(operation, seq_of_parameters)` — execute the same query
  multiple times.
- `fetchone()` — fetch the next row.
- `fetchmany(size=cursor.arraysize)` — fetch up to `size` rows.
- `fetchall()` — fetch all remaining rows.
- `close()` — close the cursor.
- `cancel()` — cancel a running query (extension). Safe to call from another
  thread while `execute()` is waiting for the query id. The server returns the
  id only when the initial request returns (up to about 60 seconds for a long
  query), so an earlier `cancel()` takes effect then: a still-running query is
  cancelled on the server and `execute()` raises `OperationalError`
  (SQLSTATE `57014`). A query that finishes inside that window is cancelled
  locally only; its result is discarded. Once the id is known, `cancel()` only
  sends the cancel request; an `execute()` that is already polling is not
  interrupted and ends when the server reports the cancelled query.
- `fetch_df()` — fetch results as a pandas DataFrame (extension; requires the
  `[pandas]` extra).

#### Cursor attributes

- `description` — column metadata.
- `rowcount` — total rows in the result set, reported by the server after
  `execute()` (`-1` before any query is executed).
- `arraysize` — default fetch size for `fetchmany()`.

### Exception hierarchy

```
Exception
└── Warning
└── Error
    ├── InterfaceError
    └── DatabaseError
        ├── DataError
        ├── OperationalError      (auth failures, network errors)
        ├── IntegrityError
        ├── InternalError         (server errors)
        ├── ProgrammingError      (SQL syntax errors)
        └── NotSupportedError     (unsupported operations)
```

```python
import salesforce_datacloud_connector as sfdc

try:
    cursor.execute("SELECT * FROM NonexistentTable")
except sfdc.ProgrammingError as e:
    print(f"SQL error: {e}")

try:
    cursor.execute("INSERT INTO Account VALUES (...)")
except sfdc.NotSupportedError as e:
    print(f"Operation not supported: {e}")
```

Query errors carry the server's message and SQLSTATE, laid out as in the JDBC driver
(`Failed to execute query: <message>`, then `SQLSTATE: ...` and, when known, `QUERY-ID: ...`),
followed by `TRACE-ID: ...` when the response carried a trace id (also available as `e.trace_id`).
A failure without server error information gets the generic SQLSTATE `HY000` and the HTTP status line. The SQLSTATE class picks
the exception (for example `42xxx` raises `ProgrammingError`, `22xxx`
`DataError`, `23xxx` `IntegrityError`), and the exception exposes `e.sqlstate`,
`e.http_status` and `e.details` (the server's `customerDetail`, `position` and
`errorSource` when present):

```python
try:
    cursor.execute("SELECT * FROM no_such_table")
except sfdc.ProgrammingError as e:
    print(e.sqlstate)  # 42P01
    print(e)
    # Failed to execute query: table "no_such_table" does not exist [TraceId: ...]
    # SQLSTATE: 42P01
```

### `fetch_df()` extension

`cursor.fetch_df()` returns a `pandas.DataFrame` containing all remaining rows
of the most recent query. It is available only when the `[pandas]` extra is
installed:

```bash
pip install --pre "salesforce-datacloud-connector[pandas]"
```

```python
cursor.execute("SELECT Id, Name, Industry FROM Account LIMIT 5000")
df = cursor.fetch_df()
```

If pandas is missing, `fetch_df()` raises an `ImportError` with the install
command above.

## Troubleshooting

### A query with a very large parameter value fails with HTTP 403

If a query that passes a very large parameter value (for example a string of
around 1 MB) fails with HTTP 403, the request may have been rejected before
the query ran:

```python
cursor.execute("SELECT LENGTH(:s) AS n", {"s": "x" * 1_048_576})
```

The call raises an `OperationalError` whose message contains
`HTTP 403 Forbidden` (with SQLSTATE `HY000`), and `e.http_status` is `403`.
The server sends no further detail.

In this case the cause is a request-size limit enforced by the API gateway,
usually not an authentication or permissions problem. Your credentials and the
connection are fine, so re-authenticating or changing permissions will not
help.

To avoid it, keep parameter values small and do not pass large blobs or very
long strings as query parameters.

## Beta-period limitations

`2.0.0b2` is intentionally scoped:

1. **Read-only against Data Cloud** — no `INSERT`, `UPDATE`, `DELETE`, or DDL
   through the Data Cloud auth types. Local endpoints (`auth_type="none"`) accept writes.
2. **No streaming** — results buffer in memory (chunked pagination keeps
   memory bounded but does not stream row-by-row).
3. **Synchronous API only** — async client is on the V2 roadmap.
4. **No connection pooling** — create new connections as needed.
5. **No prepared statements** — parameters bind on each execution.
6. **No SQLAlchemy dialect** — direct DB-API usage only.
7. **In-memory token cache** — tokens are not persisted across runs.

These constraints will be reconsidered as the package moves from beta to GA.

## Development

The repository uses [`uv`](https://docs.astral.sh/uv/) for dependency
management and [`hatchling`](https://hatch.pypa.io/) as the build backend.

### Setup

```bash
# From the repo root
cd salesforce_datacloud_connector

# Install everything (runtime + pandas extra + dev dependency group)
uv sync --all-extras --dev
```

### Run tests

```bash
# Unit + integration tests (skips live-org E2E)
uv run pytest -m "not e2e"

# Include the live-org E2E suite (requires real Salesforce credentials —
# see tests/test_e2e_real_datacloud.py for the env vars it expects)
uv run pytest
```

### Lint

```bash
uv run ruff check salesforce_datacloud_connector tests --statistics
```

### Build

```bash
uv build
# produces dist/salesforce_datacloud_connector-<version>-py3-none-any.whl
# and  dist/salesforce_datacloud_connector-<version>.tar.gz
```

### Repo layout

The repository publishes two PyPI packages from one branch — see the
[repo-root README](../README.md) for the full layout. This package's source
lives under `salesforce_datacloud_connector/salesforce_datacloud_connector/`,
its tests under `salesforce_datacloud_connector/tests/`, and its build config
under `salesforce_datacloud_connector/pyproject.toml`.

### Contributing

Contributions are welcome. Please open an issue before starting on a large
change. PRs should include tests for new functionality and pass `ruff check`
and `pytest -m "not e2e"` locally.

See [`CONTRIBUTING.md`](../CONTRIBUTING.md) at the repo root for the full
contribution guide.

## License

BSD-3-Clause. See [`LICENSE.txt`](../LICENSE.txt) at the repo root.
