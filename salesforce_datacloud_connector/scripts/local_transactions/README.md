# Local transaction checks

Manual checks of a local Hyper's HTTP V3 transaction support, and of how
`connect(auth_type="none", autocommit=False)` uses it. CI runs only the mocked tests in
`tests/test_transactions.py`. These scripts talk to a real server.

- `hyperd.sh` starts a hyperd container with transactions enabled
  (`--grpc-transactions=true`). It serves HTTP V3 on `127.0.0.1:7485`.
- `check_transactions.py` runs the checks and prints one line per result.

## Requirements

- Docker, `curl`, and `jq` (only needed for `hyperd.sh sessions`).
- A hyperd image whose HTTP V3 server supports session tokens. `hyperd.sh`
  expects the binary at `/opt/hyper/bin/hyperd` and runs the image as
  `linux/amd64`, which is emulated on Apple silicon.
- This package's environment (`uv sync`).

## Run

From the package root (`salesforce_datacloud_connector/`):

```sh
scripts/local_transactions/hyperd.sh start <hyperd image>
uv run python -I scripts/local_transactions/check_transactions.py --container hyperd-txn-check --restart
scripts/local_transactions/hyperd.sh stop
```

- **`--container`** reads the server's query log to confirm which statements ran in
  one server session. Without it those checks are skipped.
- **`--restart`** adds a check that restarts the container in the middle of a
  transaction.
- **`--only wire`** or **`--only driver`** runs one half.
- **`hyperd.sh sessions [N]`** prints the last N queries with their session ids.
- Flags after the image in `hyperd.sh start` are passed to `hyperd run`.

## What it checks

**Wire (W)** sends raw requests to `/v3/query` and checks the server's protocol:

- `BEGIN` with `v3_session_support=true` returns a `sessionToken` in `x-hyperdb-status`.
- Later statements send the token in two places, which must match:
  - the `sessionToken` body field;
  - the `x-hyperdb-query-id` header.
- A missing or different header, or a token sent without the setting, is rejected.
- After a failed statement, later statements get `25P02` until `ROLLBACK`.
- `COMMIT` and `ROLLBACK` return no token. A used or unknown token gets `08003`.

**Driver (D)** runs the same flows through the connector:

- Cursor and Arrow queries share one transaction, and so do threads.
- `commit()`, `rollback()`, `transaction()` and `close()`.
- Failure handling: `25P02`, then `40000` from `commit()`.
- `BEGIN`/`COMMIT`/... sent as SQL is rejected.
- A server restart in the middle of a transaction.

**Writes (X, DX)** run only with `--write-table TABLE` (a table with an `INT`
column, `x` by default, or set it with `--write-column`). They insert a random
value, check isolation, rollback and commit, and delete what they inserted.
`--databases` sets the request's `databases` field, e.g.
`'[{"path": "/data/x.hyper", "alias": "x"}]'`.

These checks have not yet run against a server that accepts writes.
`hyperd.sh`'s default configuration rejects temp tables (`25006`) and attached
database files (`42501`).

## Reading the output

| Tag | Meaning |
| --- | --- |
| `PASS` / `FAIL` | Expected behaviour holds / does not. Any `FAIL` makes the exit status 1. |
| `GAP` / `FIXED` | A known gap is still open / is gone. The title states the wanted behaviour. |
| `INFO` | Observed behaviour that is not asserted. |
| `SKIP` | Not run, with the reason. |

Exit status 2 means no server answered at `--url`.

## Known gaps

These `GAP` lines have shown up so far:

- **W12, W12b, D4b, D9b: error codes do not reach the driver.**
  - The driver reads a failure from the `error` object of `x-hyperdb-status`.
  - hyperd leaves that object out. The status is only
    `"completionStatus":"ERROR"`, with the other fields null.
  - The SQLSTATE and message come only in the body, and only with
    `Accept: application/json`.
  - The driver asks for Arrow on every query. With Arrow the body is empty
    and no header names the error.
  - So the driver raises SQLSTATE `HY000` and picks the exception class from the
    HTTP status. A lost transaction (`08003`) looks like bad SQL
    (`ProgrammingError`).
- **W13: `GET /v3/query/{id}` returns `501`.** Status polling is not
  implemented.
