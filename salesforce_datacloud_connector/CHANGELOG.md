# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [3.0.0](https://github.com/forcedotcom/salesforce-cdp-connector/compare/salesforce-datacloud-connector-2.0.0...salesforce-datacloud-connector-3.0.0) (2026-12-23)


### ⚠ BREAKING CHANGES

* passing output_format to connect(), Connection or DataCloudQueryClient now raises TypeError. Drop the argument; Arrow was already the default. json columns come back as the raw JSON text.

### Bug Fixes

* add missing PEP 249 cursor methods callproc, setinputsizes and setoutputsize ([#96](https://github.com/forcedotcom/salesforce-cdp-connector/issues/96)) ([4b6faad](https://github.com/forcedotcom/salesforce-cdp-connector/commit/4b6faad5a4b6fc1afb48acad84254a899a6dbb8e))
* apply the DML guard after leading comments and fix the executemany docstring ([#103](https://github.com/forcedotcom/salesforce-cdp-connector/issues/103)) ([d87cca3](https://github.com/forcedotcom/salesforce-cdp-connector/commit/d87cca399991bee2ad1ab9c6ee5eb3720bd33d16))
* correct stale stringify comment and test unsupported parameter types ([#92](https://github.com/forcedotcom/salesforce-cdp-connector/issues/92)) ([a75007c](https://github.com/forcedotcom/salesforce-cdp-connector/commit/a75007c752e6be12f3b1faebd2ac66e29bad195b))
* encode query parameters the way Query v3 expects ([#89](https://github.com/forcedotcom/salesforce-cdp-connector/issues/89)) ([e50a972](https://github.com/forcedotcom/salesforce-cdp-connector/commit/e50a972d7cef09e1d367e3b02c6e5ecbbac7d9db))
* explain how to fix invalid_scope in the CDP token exchange ([#94](https://github.com/forcedotcom/salesforce-cdp-connector/issues/94)) ([c5e494c](https://github.com/forcedotcom/salesforce-cdp-connector/commit/c5e494c03bb81b43399d7c884ea9864713e0be71))
* honour Retry-After and expose the server trace id on errors ([#107](https://github.com/forcedotcom/salesforce-cdp-connector/issues/107)) ([d6b10e7](https://github.com/forcedotcom/salesforce-cdp-connector/commit/d6b10e71e3f055aaccdc2e35c510c5db29c7431a))
* let a per-call None drop a query setting and validate settings ([#101](https://github.com/forcedotcom/salesforce-cdp-connector/issues/101)) ([7ff8618](https://github.com/forcedotcom/salesforce-cdp-connector/commit/7ff8618ca98e9f7bcc7f721f7c93e41fdfe95aad))
* raise DB-API errors for malformed query responses ([#108](https://github.com/forcedotcom/salesforce-cdp-connector/issues/108)) ([227b4f9](https://github.com/forcedotcom/salesforce-cdp-connector/commit/227b4f918062e2f560fa76c9c4d05115576df152))
* raise default request timeout to 5 minutes and never retry the query POST ([#78](https://github.com/forcedotcom/salesforce-cdp-connector/issues/78)) ([898214e](https://github.com/forcedotcom/salesforce-cdp-connector/commit/898214ee22a8214603c017b5c998e5af178f748e))
* raise ProgrammingError for non-string SQL in Cursor.execute (W-25112393) ([#97](https://github.com/forcedotcom/salesforce-cdp-connector/issues/97)) ([cea28ab](https://github.com/forcedotcom/salesforce-cdp-connector/commit/cea28ab73a7d17bf4773483023ae13f33c87505f))
* reject conflicting schema in get_table_metadata ([#99](https://github.com/forcedotcom/salesforce-cdp-connector/issues/99)) ([9741bf8](https://github.com/forcedotcom/salesforce-cdp-connector/commit/9741bf8af3bc3405ca2d167e926398253a9f19a6))
* report the server error when the dataspace is invalid ([#93](https://github.com/forcedotcom/salesforce-cdp-connector/issues/93)) ([8dfbe10](https://github.com/forcedotcom/salesforce-cdp-connector/commit/8dfbe1019d0961ca63564659a4b4f5e6c2001223))
* reset cursor state on every execute and let cancel() work before the query id is known ([#91](https://github.com/forcedotcom/salesforce-cdp-connector/issues/91)) ([206f4c1](https://github.com/forcedotcom/salesforce-cdp-connector/commit/206f4c1e8c5d7b9def400f00a17375a6afe35803))
* return Decimal for numeric columns with scale 0 ([#87](https://github.com/forcedotcom/salesforce-cdp-connector/issues/87)) ([2b0344a](https://github.com/forcedotcom/salesforce-cdp-connector/commit/2b0344a2dade8ac4420f52f63b91e813498dbd0c))
* send the connector User-Agent on OAuth and token-exchange requests ([#95](https://github.com/forcedotcom/salesforce-cdp-connector/issues/95)) ([d206d2b](https://github.com/forcedotcom/salesforce-cdp-connector/commit/d206d2bd393a1f3185eba5f1a6ac1ab17b5eb3ee))
* skip strings, comments and dollar quotes when rewriting named parameters ([#90](https://github.com/forcedotcom/salesforce-cdp-connector/issues/90)) ([9366464](https://github.com/forcedotcom/salesforce-cdp-connector/commit/93664640f3b158c9d13e368e5cc5e4f343112ed2))
* stop silently truncating query results at 1,000,000 rows ([#77](https://github.com/forcedotcom/salesforce-cdp-connector/issues/77)) ([6cbf272](https://github.com/forcedotcom/salesforce-cdp-connector/commit/6cbf272e901c5573391cade818ed51653e47a5ac))
* support array columns in query results ([#86](https://github.com/forcedotcom/salesforce-cdp-connector/issues/86)) ([36a5eb1](https://github.com/forcedotcom/salesforce-cdp-connector/commit/36a5eb1fedbcbca19c30f8213b266290fd329194))
* surface the server error message and SQLSTATE from the error response ([#79](https://github.com/forcedotcom/salesforce-cdp-connector/issues/79)) ([f995c6c](https://github.com/forcedotcom/salesforce-cdp-connector/commit/f995c6c8358c428c8e1df3e95e058e2ce35fe445))
* validate user_agent and workload at connect ([#102](https://github.com/forcedotcom/salesforce-cdp-connector/issues/102)) ([b185ac1](https://github.com/forcedotcom/salesforce-cdp-connector/commit/b185ac15648cef6c92e8cf9988994ae256448655))


### Dependencies

* **v2:** update nanoarrow requirement from &lt;0.10.0,&gt;=0.6.0 to &gt;=0.6.0,&lt;0.11.0 in /salesforce_datacloud_connector ([#114](https://github.com/forcedotcom/salesforce-cdp-connector/issues/114)) ([9e08afb](https://github.com/forcedotcom/salesforce-cdp-connector/commit/9e08afb8585c86618739553c42a215cf6f070b32))


### Documentation

* document gateway 403 on very large query parameter values ([#106](https://github.com/forcedotcom/salesforce-cdp-connector/issues/106)) ([bfe0c1c](https://github.com/forcedotcom/salesforce-cdp-connector/commit/bfe0c1c397eb852a2900eeddc3d697211f18ab50))


### Code Refactoring

* remove the JSON output format and keep Arrow only ([#88](https://github.com/forcedotcom/salesforce-cdp-connector/issues/88)) ([da41e00](https://github.com/forcedotcom/salesforce-cdp-connector/commit/da41e006cefafdf3512ec087ff91997e0808a634))

## 2.0.0b2 — Beta release

Note: `2.0.0` was published to PyPI prematurely and has been yanked. These
changes ship as a beta until the design review is complete.

### Added
- Salesforce CLI authenticator for local/dev (#63).
- OAuth errors are surfaced, token calls are retried, requests refresh on 401,
  `cdp_token` auth is added, and JWT handling is hardened (#70).
- `User-Agent` header with an optional caller identifier (#67).
- Query settings support: `connect(query_settings=...)` sets connection-wide
  default query settings (e.g. `{"time_zone": "UTC"}`), and
  `cursor.execute(operation, parameters, settings=...)` supplies or overrides
  settings for a single query. Per-call settings take precedence over the
  connection-level defaults on key collision. Settings map to the server's
  Hyper connection/session settings — see
  https://tableau.github.io/hyper-db/docs/hyper-api/connection#connection-settings.

### Changed
- Raised DB-API `threadsafety` from `1` to `2`: threads can share a Connection
  when each thread uses its own cursor. CDP token cache access is synchronized
  so concurrent cache misses perform one exchange.
- `cursor.rowcount` now reports the total number of rows in the result set
  after `execute()`, as read from the server's query status, instead of always
  returning `-1`. It remains `-1` before any query is executed and is reset to
  `-1` at the start of each `execute()` so a failed execution does not report a
  stale count (DB-API 2.0 / PEP 249).
- Query results use the Arrow IPC wire format instead of JSON. The JSON
  format is no longer available (see Removed).
- `pyarrow` moved out of the `[pandas]` optional dependency extra into the
  dev dependency group — it is only needed to build Arrow IPC test fixtures,
  not by `pandas` support at runtime (`nanoarrow` is the runtime Arrow
  dependency).
- `nanoarrow` is now upper-bounded (`>=0.6.0,<0.10.0`) instead of unbounded,
  so a future major `nanoarrow` release can't silently change how Arrow
  values map to Python types (e.g. timestamps) underneath
  `convert_datacloud_value` without a deliberate version bump here.

### Removed
- **Breaking:** the `output_format` argument of `connect()` and `Connection`,
  together with the JSON result parsing. Results are always Arrow, so passing
  `output_format` (including `"arrow"`) now raises `TypeError`; drop the
  argument. `ColumnMetadata.from_dict` and `QueryResponse.from_dict` were
  removed with it. A `json` column is returned as its JSON text.

## 2.0.0b1 — Beta release (TBD)

First public beta of the new `salesforce-datacloud-connector` package, the
successor to `salesforce-cdp-connector`. Distributed as a pre-release on PyPI;
install with `pip install --pre salesforce-datacloud-connector`.

### Added
- DB-API 2.0 compliant driver targeting the Salesforce Data Cloud Query API
  (V3 driver path).
- Four OAuth authentication flows:
  - Username/Password (`UsernamePasswordAuthenticator`)
  - JWT Bearer Token (`JWTAuthenticator`)
  - Refresh Token (`RefreshTokenAuthenticator`)
  - Client Credentials (`ClientCredentialsAuthenticator`)
- Salesforce CLI authenticator (`SfCliAuthenticator`, `auth_type="sf_cli"`) for
  local/dev — reuses the org the `sf` CLI is already authenticated against
  instead of requiring a connected app.
- Connection-level support for `dataspace` and `workload`.
- Cursor surface: `execute`, `executemany`, `fetchone`, `fetchmany`,
  `fetchall`, iteration, `description`, `rowcount`, `arraysize`, and `cancel`.
- Named-parameter style (`:param`) with safe parameter binding.
- Automatic pagination for large result sets with chunked fetching.
- Type conversion from Data Cloud types to Python types (str, int, Decimal,
  float, bool, datetime.date, datetime.datetime).
- Full DB-API 2.0 exception hierarchy.
- `pandas` integration via `cursor.fetch_df()` and `pandas.read_sql()`,
  installed as the optional `[pandas]` extra
  (`pip install --pre "salesforce-datacloud-connector[pandas]"`).
- Token caching with automatic refresh.
- Long-polling for async query execution and retry logic for transient
  failures.
- Context manager support for connections and cursors.
- Module globals: `apilevel = "2.0"`, `threadsafety = 1`,
  `paramstyle = "named"`.

### Notes
- This is a beta release. Public API may change before GA. Pin your version
  explicitly in production environments.
- Read-only operations (SELECT). No INSERT/UPDATE/DELETE/DDL.
- Synchronous API only; async client is on the V2 roadmap.
- See the README for migration guidance from `salesforce-cdp-connector`.
