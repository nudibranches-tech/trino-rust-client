# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://book.async.rs/overview/stability-guarantees.html).

## [Unreleased]

## [0.13.0] - 2026-12-16

> Upgrading from 0.12.x? See the [migration guide](MIGRATION.md). Most of this release is upstreamed from the [Stackable fork](https://github.com/stackabletech/trino-rust-client) — thanks Malte Sander (Stackable) and Andrew Kenworthy (Stackable).

### Added
- Selectable rustls crypto provider through cargo features: `rustls-aws-lc-rs` (default, unchanged behaviour), `rustls-ring` and `rustls-no-provider`. `reqwest`'s `rustls` feature hardwires `aws-lc-rs`, and because cargo features are additive there was no way for a dependent to opt out of the heavy `aws-lc-sys` C build. With `default-features = false, features = ["rustls-ring"]` (or `rustls-no-provider` plus your own `CryptoProvider`), `aws-lc-rs` no longer enters the dependency graph [#70](https://github.com/nudibranches-tech/trino-rust-client/issues/70), thanks @andrehp ([#71](https://github.com/nudibranches-tech/trino-rust-client/pull/71))
- Under `rustls-ring`, `ClientBuilder::build` installs `ring` as the process default rustls provider when none is installed yet, so nothing has to be set up in `main`. A bare `rustls-no-provider` build leaves that to the caller — `reqwest` panics while building its client if no provider is installed
- `Client::pager` / `QueryPager` — page through a query one page at a time, with the schema (`columns()`) and `query_id()` resolved up front and an explicit `cancel()`. Resolves spooled segments correctly, so a consumer that needs incremental delivery *and* a cancellable query no longer has to hand-roll paging over `get`/`get_next` (which cannot decode spooled data) — Malte Sander (Stackable)
- `RowStream::query_id` and `RowStream::cancel` — inspect the streaming query's id and cancel it explicitly, reporting failure. `cancel` goes through the client's normal request path, so it retries under the `RetryPolicy` and re-authenticates an expired OAuth2 token, and it treats `204` as success — matching `QueryPager::cancel`. Dropping a `RowStream` still cancels best-effort without reporting, using only a cached token: a destructor must not block on an interactive login — Malte Sander (Stackable)
- `Client::decode_page` — decode one result page's data into rows, resolving a spooled page's segments (fetch, decode against the query's column metadata, acknowledge) and returning a direct page's rows as they arrive. `QueryPager` uses it, so a consumer that must own its own paging loop, as an ODBC driver does, gets the same decoder rather than hand-rolling one that cannot read spooled data — Malte Sander (Stackable)
- `ClientBuilder::without_user` — build a client that sends no `X-Trino-User`, leaving the user to be taken from the authenticated identity. Interactive OAuth 2.0 needs this: the identity provider decides who you are, and Trino reads a header that *disagrees* with the authenticated identity as an impersonation request (`checkCanImpersonateUser`) rather than ignoring it — so a client that could only ever send a name would have its connection refused for the user's own account whenever that name did not match the provider's user-mapping exactly. `ClientBuilder::new` is unchanged, and `session_user` still expresses deliberate impersonation. Building with neither a user nor authentication is now `Error::MissingUser`, caught at `build` rather than surfacing as an opaque `400 User must be set` on the first query (new `Error::MissingUser`) — Malte Sander (Stackable)
- `Auth::new_oauth2_with_config(OAuth2Config { .. })` — set the redirect handler and the token-poll budget when the `Auth` is built — Malte Sander (Stackable)
- `ClientBuilder::timezone` and `ClientBuilder::role` / `ClientBuilder::roles` — `Session::timezone` and `Session::roles` were sent on the wire and parsed back from `X-Trino-Set-Role`, but nothing could construct them, so the coordinator's default time zone always won and the role map was permanently empty. Roles are required by Hive and Iceberg under `sql-standard` security. `chrono_tz::Tz` is re-exported as `trino_rust_client::Tz` so setting a time zone needs no extra dependency — Malte Sander (Stackable)
- `Client::session_snapshot` — read the session state Trino changes at runtime. `USE`, `SET SESSION`, `SET ROLE` and `PREPARE` were all tracked from the `X-Trino-Set-*` response headers and none of it was readable, so an application could not tell which catalog or schema it was actually on after a `USE`. The snapshot is taken under one read lock, so its fields are mutually consistent — Malte Sander (Stackable)
- `ClientBuilder::session_user` — run statements as another user (`X-Trino-User`) while authenticating as the connection principal, matching the JDBC driver's `sessionUser`. Builder-time only: session state accumulates per client, so one client per impersonated user keeps it from leaking across identities — Malte Sander (Stackable)
- `ClientBuilder::locale` — sent as `X-Trino-Language`. The header constant existed but had no backing field — Malte Sander (Stackable)
- `ClientBuilder::extra_header` / `extra_headers` — arbitrary headers on every request, for gateways and proxies that need them. Validated at `build` time: a malformed name or value is `Error::InvalidHeader`, and a collision with a header the client manages is `Error::ReservedHeader`, because `reqwest` appends rather than replaces and a collision would send two values instead of one — Malte Sander (Stackable)
- `ClientBuilder::client_capability` / `client_capabilities` — advertise extra capabilities on top of `PARAMETRIC_DATETIME` and `PATH`, which the client always sends and cannot be told to drop (the type decoder depends on both) — Malte Sander (Stackable)
- `ClientBuilder::proxy` and `Proxy` — route all traffic through an HTTP or HTTPS proxy, optionally with Basic credentials. SOCKS is rejected at construction rather than failing at connect time, since reqwest's `socks` feature is not enabled (`Error::InvalidProxy`) — Malte Sander (Stackable)
- `Ssl::identity` and `Identity` — client-certificate (mutual TLS) authentication, from a PEM holding the certificate chain and a PKCS#8 key. PEM only: the crate builds reqwest on rustls, which accepts neither PKCS#12 nor JKS — Malte Sander (Stackable)
- `TlsVerification` — `Full` (default), `CaOnly` (verify the chain, skip the hostname, matching JDBC's `SSLVerification=CA`) and `None`. `CaOnly` requires a root certificate set with `Ssl::root_cert`: rustls only permits skipping hostname verification when the trust store is supplied explicitly, and doing so excludes the platform's own roots — so without one the client would trust nothing at all. `build` reports that rather than failing every connection — Malte Sander (Stackable)

### Changed
- Replaced the unmaintained `paste` crate ([RUSTSEC-2024-0436](https://rustsec.org/advisories/RUSTSEC-2024-0436)) with its maintained drop-in fork `pastey`, and `lazy_static` with `std::sync::LazyLock`
- `trino-rust-client-macros` 0.7.3: updated `syn` 2 to 3 and `structmeta` 0.3 to 0.4 (no change to the generated code)
- Post-quantum TLS by default: `rustls-aws-lc-rs` now enables rustls's `prefer-post-quantum`, so the hybrid `X25519MLKEM768` key exchange is offered first instead of last. `rustls-ring` has no ML-KEM support (classical groups only); with `rustls-no-provider` the key exchange is your provider's. The minimum `rustls` requirement is now 0.23.22
- **Breaking:** the crate's default features now include `rustls-aws-lc-rs`, and a build with no TLS backend feature fails with a `compile_error!`. `default-features = false` previously still got rustls with `aws-lc-rs` (the feature was hardwired on the `reqwest` dependency); it now has to name a TLS backend feature. See the [migration guide](MIGRATION.md)
- **Breaking:** `QueryResultData::into_vec` returns `Result<Vec<T>, Error>` and no longer decodes spooled pages at all (inline segments included). Decoding spooled rows needs the HTTP client and the query's column metadata, which `QueryResultData` does not have; use `Client::pager`, `Client::stream` or `Client::get_all`. See the [migration guide](MIGRATION.md) — Malte Sander (Stackable)
- **Breaking:** `ClientBuilder::spooling_encoding` takes a typed `SpoolingEncoding` instead of `impl ToString`, and spooling is opt-in (previously it defaulted to `json+zstd`). An invalid encoding string is no longer silently replaced by `json+zstd` with a warning — convert explicitly with `SpoolingEncoding::try_from(..)`. `Session::spooling_encoding` is now `Option<SpoolingEncoding>` and only exists under the `spooling` feature. See the [migration guide](MIGRATION.md) — Malte Sander (Stackable)
- **Breaking:** `decompress_segment_bytes` and `decode_inline_segment` take a third argument, `uncompressed_size: Option<usize>`, and `SegmentFetcher::fetch_segment` / `fetch_segments` return `SegmentBytes` rather than raw `Vec<u8>`. Pass the segment metadata's `uncompressedSize`, now readable with `uncompressed_size()` on the segment metadata; `None` is accepted for `json` and `json+zstd` and is an error for `json+lz4`. See the [migration guide](MIGRATION.md) — Malte Sander (Stackable)
- **Breaking:** OAuth2 token polling is bounded by a single deadline. `max_poll_attempts` is gone and `poll_timeout` is the only budget, raised from 120s to **300s** — Trino long-polls the token endpoint for ~10s, so the old 10-attempt cap ended the login after ~100s and the 120s timeout never applied. A `min_poll_interval` (default 1s) now paces the loop so a coordinator or proxy that answers immediately cannot exhaust the budget in milliseconds. See the [migration guide](MIGRATION.md) — Malte Sander (Stackable)
- **Breaking:** `Auth::with_poll` is removed; pass an `OAuth2Config` to `Auth::new_oauth2_with_config` instead. `with_poll` rebuilt the shared `OAuth2State`, so calling it discarded any cached token and left existing `Client` clones on the old settings. See the [migration guide](MIGRATION.md) — Malte Sander (Stackable)
- **Breaking:** `error::TrinoRetryResult` and `error::TrinoStats` are removed. Deprecated in 0.12.x; they existed only for the redundant final fetch `execute` no longer makes; `QueryResult` supersedes them with the same fields and a fully typed `stats`. See the [migration guide](MIGRATION.md) — Malte Sander (Stackable)
- **Breaking:** `ClientBuilder::no_verify(bool)` is replaced by `ClientBuilder::tls_verification(TlsVerification)`. Two verification knobs with a precedence rule between them is how connections end up silently insecure, so the boolean is gone rather than deprecated. See the [migration guide](MIGRATION.md) — Malte Sander (Stackable)
- **Breaking:** `Ssl`'s fields are private; construct it with `Ssl::new().root_cert(..).identity(..)`. This is what makes room for the client-certificate identity without a second breaking change later. See the [migration guide](MIGRATION.md) — Malte Sander (Stackable)
- **Breaking (behaviour):** a root certificate set with `Ssl::root_cert` is the whole trust store for the coordinator connection, replacing the platform's roots rather than joining them. `TlsVerification::Full` previously passed it to reqwest's (now deprecated) `add_root_certificate`, which left the platform's roots in place, so a chain they trusted was accepted even though the caller had named a different anchor. That defeats the point of naming one: a caller pinning a private CA went on accepting whatever any public CA issued for the same host, and verification depended on what the machine happened to trust, the same call refusing a chain on one host and accepting it on another whose store held the CA. `TlsVerification::CaOnly` already replaced the store and is unchanged. A coordinator with a publicly issued certificate needs no root certificate and is unaffected; a caller relying on a named root *and* the platform's roots together has to drop the root certificate. See the [migration guide](MIGRATION.md) — Malte Sander (Stackable)
- **Breaking:** `Session::user` is `Option<String>`, so a client can send no `X-Trino-User` at all. Breaking on paper only, and deliberately not in the migration guide: `Session` has no public constructor (`SessionBuilder` is `pub(crate)`), `Client`'s field is private, and nothing public hands one out — so no released version could read or write it. `ClientBuilder::new` keeps its signature and every existing call site compiles unchanged — Malte Sander (Stackable)
- `Client::get` and `Client::get_next` honour the client's `RetryPolicy`. `get` retries only when the submit was definitely not processed (a connect failure or a 503), so a non-idempotent statement is never sent twice; `get_next` retries any transient failure, a page fetch being an idempotent GET. The internal `get_retry` / `get_next_retry` pair is gone, so every entry point shares one policy and a consumer driving `get` / `get_next` directly gets the retries it configured — Malte Sander (Stackable)
- `X-Trino-Client-Capabilities` is now sorted, so the default value is `PARAMETRIC_DATETIME,PATH` rather than `PATH,PARAMETRIC_DATETIME`. Trino treats it as a set, so this is not a behavioural change — Malte Sander (Stackable)
- `src/client.rs` is split into `src/client/mod.rs` and `src/client/builder.rs`. No public path changes — Malte Sander (Stackable)
- `Client::execute` makes one HTTP request fewer: the final page is read from its pagination loop instead of being re-fetched
- Updated the `zstd` requirement (spooling) from 0.13 to 0.14, picking up fixes for published security advisories — thanks Andrew Kenworthy (Stackable)
- Raised the minimum supported Rust version (MSRV) from **1.88** to **1.89**: `uuid` 1.29 requires rustc 1.89, which broke the MSRV CI job on every PR

### Fixed
- **`Client::execute` bypassed authentication on its final result fetch.** It ended by re-fetching the last page with a bare GET that skipped the shared request pipeline, so the request carried no `Authorization` (for any `Auth` variant), `X-Trino-User` or `User-Agent`, and got neither the `RetryPolicy` nor the OAuth2 `401`-challenge retry. `execute` therefore failed against any authenticated coordinator — as a misleading `Error::HttpError("error decoding response body")` rather than `Error::HttpNotOk`, and only after the statement had run — while `get_all` / `stream` succeeded on the same client. It now reports the last page of its own pagination loop
- `Client::execute` no longer returns `Error::InternalError("No next URI available for execution result")` when the first response carries no `next_uri`
- **Spooled results silently returned zero rows.** On the `Client::get` / `Client::get_next` paging path, `QueryResultData::into_vec` caught every spooled-segment failure and returned an empty `Vec`, so a consumer received no rows and no error for any result the coordinator spooled — data loss presented as success. Without the `spooling` feature the same input panicked instead. `into_vec` now returns `Result` and never panics. Spooled result data is resolved on the manual paging path by the new `Client::pager` — Malte Sander (Stackable)
- **Enabling the `spooling` cargo feature changed wire behaviour on its own.** The session defaulted to advertising `X-Trino-Query-Data-Encoding: json+zstd`, and there was no way to turn it off, so simply compiling the feature — including because another crate in the dependency graph enabled it — made the coordinator spool results. Spooling is now opt-in via `ClientBuilder::spooling_encoding` — Malte Sander (Stackable)
- `Client::get_all` no longer fails with `Cannot mix Direct and Spooled protocols in same query` when a query's pages switch protocol; all paging now shares one implementation — Malte Sander (Stackable)
- **A page omitting `warnings` or `stats` no longer fails the whole query.** `Stat` now derives `Default` and defaults as a whole, and `QueryResult::stats` / `warnings` are defaulted. `id` and `info_uri` stay required — Malte Sander (Stackable)
- Spooled segment fetches now honour the client's `RetryPolicy`: transient object-storage failures (502/503/504, connect/timeout) are retried per segment; terminal responses such as an expired presigned URL (403) still fail fast — Malte Sander (Stackable)
- A failed spooled-segment fetch keeps its error class: `fetch_segments` no longer wraps every per-segment failure in `Error::InternalError`, so an expired presigned URL arrives as `Error::HttpNotOk(403, ..)` — Malte Sander (Stackable)
- **Presigned segment URLs no longer leak into logs and error messages.** A spooled segment URI carries its credential in the query string (`X-Amz-Signature` and friends); it was written verbatim into fetch/acknowledge log lines and failed-fetch errors. The query string is now redacted at each point, including inside the `reqwest` error; the error class is unchanged — Malte Sander (Stackable)
- **`json+lz4` segments can now be decoded.** Trino compresses a segment with a raw LZ4 block (no frame magic, no length prefix), which the frame reader rejected. The segment metadata's `uncompressedSize` now travels with the fetched bytes as `SegmentBytes` and is used to decode — Malte Sander (Stackable)
- **Spooled segments were fetched with the coordinator's TLS settings.** The default `SegmentFetcher` reused the coordinator's HTTP client, so a named root certificate (now the coordinator's whole trust store) made a publicly issued object-storage endpoint such as AWS S3 untrusted, and `TlsVerification::CaOnly` dropped the hostname check for storage hosts too. Requests are now routed by origin: anything on the coordinator's scheme, host and port (every `ackUri`, and the segment `uri` under the `COORDINATOR_PROXY` / `WORKER_PROXY` retrieval modes or the first hop of `COORDINATOR_STORAGE_REDIRECT`) uses the coordinator's settings, client certificate included; every other origin uses a client with the platform roots plus the named root (an in-cluster store issued by the coordinator's private CA keeps working), full hostname verification unless verification is explicitly `TlsVerification::None`, the same proxy and timeout, and no client certificate. Redirects are followed hop by hop so each hop gets the client for its own origin. A `SegmentFetcher` passed to `ClientBuilder::segment_fetcher` keeps its own HTTP client for every request, but its retry policy is replaced by the client's `RetryPolicy` at `build`
- **Spooled segments were never acknowledged.** The acknowledgement was sent as a `POST`, but Trino serves `GET /v1/spooled/ack/{identifier}` (and its Java client sends a `GET`), so every acknowledgement was rejected — logged only at `warn` — and segments stayed in storage until `fs.segment.ttl`. It is now a `GET`
- A spooled segment whose body failed to arrive (connection dropped mid-transfer) is now retried under the `RetryPolicy` and reported as `Error::HttpError` with the presigned query string redacted; it was an `Error::InternalError` whose message carried the full signed URL
- The best-effort cancellation fired when a `RowStream` or `QueryPager` is dropped now sends the same session headers as `Client::cancel` (extra headers, `X-Trino-User`), so a gateway that routes or authorises on them no longer rejects it
- `Proxy`'s `Debug` output no longer prints the Basic-auth password or a password in the proxy URL, and `Error::InvalidProxy` no longer echoes the `user:password@` of a URL that failed to parse
- The OAuth2 token-cache docs said the token lived for the process or the `Client`; it lives in the `Auth` value — clients built from clones of one `Auth` share a single login, a second `Auth::new_oauth2()` prompts again — Malte Sander (Stackable)

## [0.12.0] - 2026-08-19

> Upgrading from 0.11.x? See the [migration guide](MIGRATION.md).

### Added
- Configurable retry/backoff via `RetryPolicy` (`max_retries`, `min_delay`, `max_delay`, `jitter`) and `ClientBuilder::retry_policy`. The default preserves the previous behaviour (3 retries, 1s→2s, no jitter). Retries are now **idempotency-aware**: idempotent page fetches (`GET nextUri`) retry on any transient failure (HTTP 502/503/504, connect/timeout), while query submission (`POST /v1/statement`) only retries when the request was definitely not processed (503, connection failures) so a non-idempotent statement (`INSERT`/DDL via `execute`) is never submitted twice. Query, decode, protocol and other errors fail fast
- `Client::begin_transaction`, `Client::commit` and `Client::rollback` for driving Trino transactions, plus `Client::transaction_id` / `Client::set_transaction_id` to inspect and set the session's transaction at runtime (previously only settable at build time via `ClientBuilder::transaction_id`). `begin_transaction` verifies that the coordinator actually returned a transaction id, so `Ok(())` means a transaction is active — a `START TRANSACTION` that succeeds without a usable `X-Trino-Started-Transaction-Id` (a header-stripping proxy, or the `NONE` sentinel) is reported as `Error::Transaction` instead of silently leaving later statements outside any transaction
- `Error::Transaction` — returned when a transaction operation is attempted in a state that does not allow it (starting one while another is active, or committing/rolling back without one)
- `TransactionId::is_active`
- Interactive OAuth2 authentication (`Auth::new_oauth2` / `new_oauth2_with_handler`). On a `401` Bearer challenge the client presents the login URL (browser + stderr by default, or a custom `RedirectHandler`), polls the Trino token endpoint, and retries with the bearer token. Token is cached in-memory for the process. Coordinators with several authentication types enabled (e.g. `http-server.authentication.type=PASSWORD,OAUTH2`) send one `WWW-Authenticate` header per type, so every challenge header is scanned for the Bearer one rather than only the first

### Fixed
- **Transactions were unusable.** Trino returns a new transaction's identifier in `X-Trino-Started-Transaction-Id`, but the client parsed that header with a function that recognised only four fixed literals. A real identifier matched none of them and was silently discarded, so `START TRANSACTION` succeeded on the coordinator while every subsequent statement sent `X-Trino-Transaction-Id: NONE` and ran outside the transaction — and `COMMIT`/`ROLLBACK` could not address it. The identifier is now retained and sent on every subsequent request
- Unparseable `X-Trino-Set-Role` header values are now logged instead of being dropped silently

### Changed
- **Breaking:** `TransactionId` now models what the `X-Trino-Transaction-Id` header actually carries: `NoTransaction | Id(String)`. The `StartTransaction`, `RollBack` and `Commit` variants are removed — they are SQL statements, not header values, and sending them produced a header Trino does not accept. `to_str` is replaced by `as_header_value(&self) -> &str` and `from_str` by the infallible `from_header_value(&str) -> Self`. `TransactionId` is no longer `Copy` (it now owns a `String`); it is still `Clone`, and now also `PartialEq` and `Eq`. See the [migration guide](MIGRATION.md)
- **Breaking:** `Auth` is now `#[non_exhaustive]` and has a new `OAuth2` variant. Exhaustive `match` on `Auth` must add a wildcard arm
- Updated the `base64` requirement from 0.22 to 0.23
- Raised the minimum supported Rust version (MSRV) from **1.86** to **1.88**. The `icu_*` crates, pulled in transitively through `url` → `idna`, now require rustc 1.88; the CI job that enforces the MSRV was bumped to match

## [0.11.0] - 2026-07-19

> Upgrading from 0.10.x? See the [migration guide](MIGRATION.md).

### Added
- `Client::get_all`, `Client::get` and `Client::execute` now accept `impl Into<String>` for the SQL, so `&str` literals work without `.to_string()` (consistent with `Client::stream`). Existing `String` call sites are unaffected
- `VarBinary` type for Trino `VARBINARY` columns — decodes/encodes the base64 wire format into raw bytes (`base64` is now a core dependency). Confirmed that `Json` (`serde_json::Value`) and `TimestampWithTimeZone` (`chrono::DateTime<FixedOffset>`) already decode, and added tests
- Crate-level documentation with a runnable quickstart, and doc comments on the core public API (`Client`, `ClientBuilder`, `get_all`/`get`/`get_next`/`cancel`, `ExecuteResult`). docs.rs now builds with all features
- `QueryError::kind()` returning a `#[non_exhaustive]` `TrinoErrorKind` enum, for ergonomic, discoverable matching on the common Trino error names (`TableNotFound`, `SchemaNotFound`, `SyntaxError`, …) without comparing raw strings; falls back to `TrinoErrorKind::Other`
- `Client::stream` — lazily stream query rows page by page without buffering the whole result set in memory (Direct and Spooled protocols). Returns a `RowStream` that resolves the result columns up front (`RowStream::columns() -> &[Column]`), implements `futures::Stream`, is `Send`/`Unpin`, and best-effort cancels the query on the coordinator if dropped before completion

### Changed
- Declared a minimum supported Rust version (MSRV) of **1.86** and added a CI job that enforces it
- Unsupported Trino column types now fail with `Error::UnsupportedType` naming the type (e.g. `unsupported Trino type: HyperLogLog`) instead of a generic error
- Switched logging from the `log` crate to [`tracing`](https://docs.rs/tracing): the same events are now emitted via `tracing`, and `get_all` / `stream` / `execute` are wrapped in a span carrying the `query_id` for per-query correlation. Install a `tracing` subscriber to see them
- The library now depends on `tokio` with only the `rt` and `sync` features instead of `full`, shrinking the dependency footprint and compile time for consumers (no longer pulls `fs`/`process`/`signal`/…). Tests and examples keep the fuller feature set via dev-dependencies
- **Breaking:** Restructured the `Error` enum for consistent, matchable errors. A Trino query failure is now a single `Error::Query(Box<QueryError>)` carrying the full structured error — match on `error_code` / `error_name` / `error_type`, or reach it via `std::error::Error::source()` (the top-level `Display` stays concise: `query error [NAME]: message`). Both the query and execute code paths now map failures identically (and `error_code == 4` still maps to `Error::Forbidden`). Added typed `Error::Decode`, `Error::Tls` and `Error::Protocol` variants in place of many stringly `InternalError`s. `Error` is now `#[non_exhaustive]` so future variants can be added without a breaking change
- **Breaking:** Unified the two Trino error representations — removed `error::TrinoError`/`TrinoErrorLocation`; `TrinoRetryResult::error` is now `Option<models::QueryError>`, and `QueryError::failure_info` is now `Option<FailureInfo>`

### Removed
- **Breaking:** Removed the name-mapped `Error` variants (`CatalogNotFound`, `SchemaNotFound`, `TableNotFound`, `TableAlreadyExists`, `InvalidCatalog`, …) and the unused `Error::EmptyData` (no longer produced since zero-row queries return an empty result). Match on the structured `Error::Query`'s `error_name` instead

## [0.10.0] - 2026-07-18
### Security
- Updated dependencies to remediate 13 RustSec advisories in transitive crates, including `aws-lc-sys` (X.509/PKCS7 validation bypasses, timing side-channel), `quinn-proto` (DoS, memory exhaustion), `rustls-webpki` (CRL/name-constraint validation, parsing panic), `bytes` (integer overflow) and `slab` (out-of-bounds, yanked) [#44](https://github.com/nudibranches-tech/trino-rust-client/pull/44)

### Changed
- Refreshed direct dependency versions (`backon`, `chrono`, `futures`, `http`, `log`, `regex`, `reqwest`, `serde_json`, `tokio`, `tracing-subscriber`, `uuid`) [#44](https://github.com/nudibranches-tech/trino-rust-client/pull/44)
- Replaced the unmaintained `dotenv` dev-dependency with the maintained `dotenvy` [#44](https://github.com/nudibranches-tech/trino-rust-client/pull/44)
- Bumped `trino-rust-client-macros` to 0.7.2 (adds `#[trino(rename = "...")]` support)

### Removed
- **Breaking:** Removed the unused `Trino` feature [#40](https://github.com/nudibranches-tech/trino-rust-client/pull/40)
- **Breaking:** The optional `spooling` codec dependencies (`base64`, `zstd`, `lz4`, `flate2`) are no longer exposed as standalone public features; they are now declared via `dep:` and can only be enabled through the `spooling` feature [#40](https://github.com/nudibranches-tech/trino-rust-client/pull/40)

### Added
- Support configuring the name of the result field when using the `Trino` derive macro [#43](https://github.com/nudibranches-tech/trino-rust-client/pull/43)
- Derive `Serialize` on the result, error, stat, warning and segment model types to allow serializing query results (credit to [@sbernauer](https://github.com/sbernauer), originally [#42](https://github.com/nudibranches-tech/trino-rust-client/pull/42))

## [0.9.3] - 2026-02-19
### Added
- `auth_http_insecure` option to allow authentication over HTTP [#34](https://github.com/nudibranches-tech/trino-rust-client/pull/34)

### Changed
- Boxed `reqwest::Error` and `QueryError` in error enum to reduce `Result` size [#32](https://github.com/nudibranches-tech/trino-rust-client/pull/32)
- Removed unnecessary `clippy::result_large_err` suppressions [#32](https://github.com/nudibranches-tech/trino-rust-client/pull/32)
- Masked JWT token in `Auth::Jwt` debug output [#34](https://github.com/nudibranches-tech/trino-rust-client/pull/34)
- Refreshed dependency versions [#35](https://github.com/nudibranches-tech/trino-rust-client/pull/35)

## [0.9.2] - 2025-11-20
### Changed
- Bumped trino-rust-client-macros to 0.7.1
- Integration tests are no longer published to crates.io

## [0.9.1] - 2025-11-20
### Added
- Spooling protocol support for efficient large result set handling [#26](https://github.com/nudibranches-tech/trino-rust-client/pull/26)
- New `spooling_encoding` configuration option (supports json+zstd, json+lz4, json+gzip)
- New `max_concurrent_segments` configuration for controlling concurrent downloads
- Spooling feature flag with compression support (zstd, lz4, gzip)

### Changed
- Bumped trino-rust-client-macros to 0.7.0

## [0.8.0] - 2025-01-XX
### Added
- Return execute result with operation type and counts [#24](https://github.com/nudibranches-tech/trino-rust-client/pull/24)

### Fixed
- Fixed prepared statement header decoding [#23](https://github.com/nudibranches-tech/trino-rust-client/pull/23)
- Ensure finished prepared statement's results are parsed accordingly [#22](https://github.com/nudibranches-tech/trino-rust-client/pull/22)

## [0.5.1] - 2023-10-19
- Make Client::get and some functions public [#29](https://github.com/nooberfsh/prusto/pull/29)

## [0.5.0] - 2023-02-27
- v0.5.0 can be used with stable rust.
- Add SSL root certificate support [#22](https://github.com/nooberfsh/prusto/pull/22)
- Provide a feature flag for running as presto client [#19](https://github.com/nooberfsh/prusto/pull/19)

## [0.4.0] - 2022-02-07
- Use `Rust 2021`

## [0.3.0] - 2021-05-26
- Use `Trino` protocol
- Add `execute` to `Client`
- Add more session properties
- Fix deserialization of `ClientTypeSignatureParameter`

## [0.2.0] - 2021-01-06
- Add `len`, `as_slice` methods to `DataSet<T>`
- Update `tokio` stack to 1.0
- Use `rustls` instead of `native-tls`

## [0.1.2] - 2020-10-30
-  Make `QueryError::error_location` optional

## [0.1.1] - 2020-10-09
- Add `'static` bound to key and value types of map like types

## [0.1.0] - 2020-10-01
- Initial release

[Unreleased]: https://github.com/nudibranches-tech/trino-rust-client/compare/0.13.0...HEAD
[0.13.0]: https://github.com/nudibranches-tech/trino-rust-client/compare/0.12.0...0.13.0
[0.12.0]: https://github.com/nudibranches-tech/trino-rust-client/compare/0.11.0...0.12.0
[0.11.0]: https://github.com/nudibranches-tech/trino-rust-client/compare/0.10.0...0.11.0
[0.10.0]: https://github.com/nudibranches-tech/trino-rust-client/compare/0.9.3...0.10.0
[0.9.3]: https://github.com/nudibranches-tech/trino-rust-client/compare/0.9.2...0.9.3
[0.9.2]: https://github.com/nudibranches-tech/trino-rust-client/compare/0.9.1...0.9.2
[0.9.1]: https://github.com/nudibranches-tech/trino-rust-client/compare/0.8.0...0.9.1
[0.8.0]: https://github.com/nudibranches-tech/trino-rust-client/compare/0.5.1...0.8.0
[0.5.1]: https://github.com/nooberfsh/prusto/compare/v0.5.0...v0.5.1
[0.5.0]: https://github.com/nooberfsh/prusto/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/nooberfsh/prusto/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/nooberfsh/prusto/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/nooberfsh/prusto/compare/v0.1.2...v0.2.0
[0.1.2]: https://github.com/nooberfsh/prusto/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/nooberfsh/prusto/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/nooberfsh/prusto/tree/v0.1.0
