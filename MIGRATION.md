# Migration guide

Guidance for upgrading across breaking releases. See [CHANGELOG.md](CHANGELOG.md)
for the full list of changes.

## 0.12.x → 0.13.0

### `default-features = false` now needs a TLS backend feature

The rustls crypto provider is selectable: `rustls-aws-lc-rs` (default),
`rustls-ring` or `rustls-no-provider`. Builds with default features are
unaffected. Builds with `default-features = false` used to get `aws-lc-rs`
anyway and now have to add one of those features — `rustls-aws-lc-rs` to keep
the same backend, `rustls-ring` to drop the `aws-lc-sys` C build. See the
[README](README.md#tls-provider) for the feature matrix.

### `QueryResultData::into_vec` returns `Result`

It previously returned `Vec<T>`, turning any spooled-segment failure into an
empty result — silent data loss — and panicking when the `spooling` feature was
off. It now reports instead.

**Before:**

```rust
let rows = page.data.unwrap().into_vec();   // silently empty for spooled data
```

**After:**

```rust
let rows = page.data.unwrap().into_vec()?;  // Err(Error::Protocol) for spooled data
```

For queries that may spool, page with `Client::pager` (or use `Client::stream` /
`Client::get_all`), which resolve segments properly.

### Spooling is opt-in and the encoding is typed

Previously the client advertised `json+zstd` as soon as the `spooling` feature
was compiled in, with no way to disable it, and an invalid encoding string was
silently replaced by `json+zstd`.

**Before:**

```rust
// spooling was on by default; this call only changed the encoding
let client = ClientBuilder::new("user", "localhost")
    .spooling_encoding("json+lz4")
    .build()?;
```

**After:**

```rust
use trino_rust_client::spooling::SpoolingEncoding;

// no call => no spooling; the coordinator returns rows inline
let client = ClientBuilder::new("user", "localhost")
    .spooling_encoding(SpoolingEncoding::JsonLz4)
    .build()?;

// from runtime config, convert explicitly:
let encoding = SpoolingEncoding::try_from(cfg.encoding.as_str())?;
```

### Spooled-segment decoding takes the uncompressed size

`json+lz4` segments are raw LZ4 blocks, which cannot be decoded without their
decompressed size. The low-level decoding API now carries it. This only
affects code that fetches or decodes segments itself; `get_all`, `stream`,
`pager` and `decode_page` do this for you.

**Before:**

```rust
use trino_rust_client::spooling::{decode_inline_segment, decompress_segment_bytes};

let bytes: Vec<u8> = fetcher.fetch_segment(&segment).await?;
let json = decompress_segment_bytes(&bytes, &encoding)?;
let inline = decode_inline_segment(&data, "json+zstd")?;
```

**After:**

```rust
use trino_rust_client::spooling::{decode_inline_segment, decompress_segment_bytes, SegmentBytes};

let seg: SegmentBytes = fetcher.fetch_segment(&segment).await?;
let json = decompress_segment_bytes(&seg.data, &encoding, seg.uncompressed_size)?;

// the size comes from the segment metadata's `uncompressedSize`
let size = metadata.uncompressed_size().and_then(|n| usize::try_from(n).ok());
let inline = decode_inline_segment(&data, "json+zstd", size)?;
```

`fetch_segments` likewise returns `Vec<SegmentBytes>`. `None` is accepted for
`json` and `json+zstd` and is an error for `json+lz4`.

### OAuth2 polling is bounded by one deadline

`max_poll_attempts` is removed. Two bounds that could silently disagree became
one: whichever was smaller won, and with Trino's ~10s long-poll it was always the
attempt count, capping interactive logins at ~100s regardless of `poll_timeout`.

**Before:**

```rust
let auth = Auth::new_oauth2().with_poll(10, Duration::from_secs(120));
```

**After:**

```rust
// poll_timeout is the whole budget; min_poll_interval paces the loop
let auth = Auth::new_oauth2_with_config(OAuth2Config {
    poll_timeout: Duration::from_secs(300),
    ..Default::default()
});
```

The default budget is now 300s (was an effective ~100s).

### `Auth::with_poll` replaced by `OAuth2Config`

`with_poll` constructed a new `OAuth2State` behind a new `Arc`, so it dropped any
token already acquired and any `Client` holding the previous `Auth` kept the old
settings. Poll settings are now fixed when the `Auth` is built.

**Before:**

```rust
let auth = Auth::new_oauth2_with_handler(Arc::new(my_handler))
    .with_poll(10, Duration::from_secs(120));
```

**After:**

```rust
let auth = Auth::new_oauth2_with_config(OAuth2Config {
    handler: Arc::new(my_handler),
    poll_timeout: Duration::from_secs(300),
    ..Default::default()
});
```

### `TrinoRetryResult` and `TrinoStats` removed

These modelled the response of a redundant extra request `execute` made after
draining its pages. That request is gone, and `QueryResult` already carries the
same information with a richer `stats`.

**Before:**

```rust
use trino_rust_client::error::TrinoRetryResult;

let result: TrinoRetryResult = /* ... */;
let count = result.update_count;
let state = result.stats.state;
```

**After:**

```rust
use trino_rust_client::{QueryResult, Row};

let result: QueryResult<Row> = client.get_next(&uri).await?;
let count = result.update_count;
let state = result.stats.state;
```


### TLS verification is a three-state enum

`no_verify(bool)` could only express "verify everything" or "verify nothing".
`TlsVerification::CaOnly` adds JDBC's `SSLVerification=CA` — check the
certificate chain, skip the hostname — for coordinators reached under a name
their certificate does not carry.

**Before:**

```rust
let client = ClientBuilder::new("user", "trino.example.com")
    .secure(true)
    .no_verify(true)
    .build()?;
```

**After:**

```rust
use trino_rust_client::TlsVerification;

let client = ClientBuilder::new("user", "trino.example.com")
    .secure(true)
    .tls_verification(TlsVerification::None)
    .build()?;
```

`no_verify(false)` was the default and has no replacement — drop the call, or
write `.tls_verification(TlsVerification::Full)` to say so explicitly.

`CaOnly` additionally **requires** a root certificate. rustls only permits
skipping hostname verification when the trust store is supplied explicitly, and
supplying it excludes the platform's own roots, so without one the client would
trust nothing at all. `build` returns `Error::Tls` saying so:

```rust
let client = ClientBuilder::new("user", "trino.internal")
    .secure(true)
    .ssl(Ssl::new().root_cert(Ssl::read_pem(&"/path/root.pem")?))
    .tls_verification(TlsVerification::CaOnly)
    .build()?;
```

### `Ssl` is built, not constructed literally

`Ssl` gained a client-certificate identity, so its fields are private and set
through builder methods.

**Before:**

```rust
.ssl(Ssl {
    root_cert: Some(Ssl::read_pem(&"/path/root.pem")?),
})
```

**After:**

```rust
.ssl(Ssl::new().root_cert(Ssl::read_pem(&"/path/root.pem")?))
```

To present a client certificate as well:

```rust
use trino_rust_client::ssl::Identity;

.ssl(Ssl::new()
    .root_cert(Ssl::read_pem(&"/path/root.pem")?)
    .identity(Identity::read_pem(&"/path/client.pem")?))
```

The identity PEM must hold the certificate chain followed by a PKCS#8 private
key. PKCS#12 and JKS are not supported — the crate builds `reqwest` on rustls.

### A root certificate replaces the platform's roots

`Ssl::root_cert` used to be *added* to the platform's trust store under
`TlsVerification::Full`, so the coordinator connection still accepted any chain
a public CA had issued for the host. The named certificate is now the whole
trust store for the coordinator connection.

Nothing changes for a coordinator with a publicly issued certificate and no
root certificate configured. If you relied on a named root *and* the platform's
roots together, drop the root certificate (a public chain) or name the CA that
actually issues the coordinator's certificate (a private chain).

Spooled segments on another origin are not affected by the pin: with the
`spooling` feature, segments served by object storage or a worker are fetched
under the platform's roots plus the named certificate, always with hostname
verification (only `TlsVerification::None` turns it off there). Requests to the
coordinator's own origin (acknowledgements, proxied segments) keep the
coordinator's settings.

## 0.11.0 → 0.12.0

### Transactions (`TransactionId` reshaped)

`TransactionId` previously carried four fixed literals and could not represent a
transaction identifier at all, which meant transactions did not work: the
identifier Trino returned was silently discarded. It now models exactly what the
`X-Trino-Transaction-Id` header carries.

`StartTransaction`, `RollBack` and `Commit` are gone. They were SQL statements,
not header values — code that set them was sending a header Trino does not
accept, and was not in a transaction either way. Use the new `Client` methods.

**Before:**

```rust
use trino_rust_client::transaction::TransactionId;

let client = ClientBuilder::new("user", "localhost")
    .transaction_id(TransactionId::StartTransaction)
    .build()?;

// ... and there was no way to commit: the id was never captured.
```

**After:**

```rust
client.begin_transaction().await?;
client.execute("INSERT INTO t VALUES (1)").await?;
client.commit().await?;   // or client.rollback().await?
```

To inspect or adopt a transaction directly:

```rust
use trino_rust_client::transaction::TransactionId;

let id = client.transaction_id().await;       // TransactionId::Id(..) when active
client.set_transaction_id(id).await;          // adopt one started elsewhere
```

Note both accessors are `async` — the session sits behind a `tokio::sync::RwLock`.

If you match on `TransactionId`, the exhaustive set is now two variants:

**Before:**

```rust
match id {
    TransactionId::NoTransaction => { /* … */ }
    TransactionId::StartTransaction => { /* … */ }
    TransactionId::RollBack => { /* … */ }
    TransactionId::Commit => { /* … */ }
}
```

**After:**

```rust
match id {
    TransactionId::NoTransaction => { /* … */ }
    TransactionId::Id(uuid) => { /* … */ }
}
```

### Accessor renames

| Before | After | Note |
|---|---|---|
| `TransactionId::to_str(&self) -> &'static str` | `TransactionId::as_header_value(&self) -> &str` | cannot be `'static` now that a variant owns a `String` |
| `TransactionId::from_str(&str) -> Option<Self>` | `TransactionId::from_header_value(&str) -> Self` | infallible: anything other than `NONE` is an identifier |

### `TransactionId` is no longer `Copy`

It owns a `String`. It is still `Clone`, and now also `PartialEq` and `Eq`. Add
`.clone()` where you relied on implicit copies.

### `Auth` is now `#[non_exhaustive]` (OAuth2 support)

`Auth` gained a new `OAuth2` variant for interactive browser-based
authentication, alongside `Basic` and `Jwt`. To let future variants be added
without another breaking release, `Auth` is now `#[non_exhaustive]` — an
exhaustive `match` no longer compiles and needs a wildcard arm.

**Before:**

```rust
match auth {
    Auth::Basic(u, p) => ...,
    Auth::Jwt(t) => ...,
}
```

**After:**

```rust
match auth {
    Auth::Basic(u, p) => ...,
    Auth::Jwt(t) => ...,
    _ => ...,            // required: Auth is now #[non_exhaustive]
}
```

To use OAuth2:

```rust
let client = ClientBuilder::new("user", "coordinator.example.com")
    .secure(true)
    .auth(Auth::new_oauth2())
    .build()?;
```

On a `401` Bearer challenge the client presents the login URL (opens a
browser and prints it to stderr by default; supply a custom `RedirectHandler`
via `Auth::new_oauth2_with_handler` to change that), polls the Trino token
endpoint, and retries the request with the bearer token once the user
completes the login. The token is cached in the `Auth` value, not globally:
clients built from clones of one `Auth` share a single login, while a second
`Auth::new_oauth2()` triggers a second one.

## 0.10.x → 0.11.0

### Error handling (restructured `Error` enum)

A Trino query failure is now a single, fully structured
`Error::Query(Box<QueryError>)` instead of a handful of data-less unit
variants. No information is lost — the query's `error_code`, `error_name`,
`error_type`, `message`, `sql_state` and `error_location` are all on the inner
`QueryError` — and every Trino error is now distinguishable (the old variants
only covered ~11 of them; everything else fell into an opaque `InternalError`).

Match on `QueryError::kind()` for the common cases, and on the raw
`error_name` / `error_code` for the long tail.

**Before:**

```rust
use trino_rust_client::error::Error;

match err {
    Error::TableNotFound => { /* … */ }
    Error::CatalogNotFound => { /* … */ }
    Error::SchemaNotFound => { /* … */ }
    _ => { /* … */ }
}
```

**After:**

```rust
use trino_rust_client::error::Error;
use trino_rust_client::models::TrinoErrorKind;

match err {
    Error::Query(q) => match q.kind() {
        TrinoErrorKind::TableNotFound => { /* … */ }
        TrinoErrorKind::CatalogNotFound => { /* … */ }
        TrinoErrorKind::SchemaNotFound => { /* … */ }
        // Full taxonomy is still reachable:
        _ => eprintln!("{} (code {}): {}", q.error_name, q.error_code, q.message),
    },
    Error::Forbidden { .. } => { /* PERMISSION_DENIED (error_code 4) */ }
    _ => { /* … */ }
}
```

Other error changes:

- **`Error` is now `#[non_exhaustive]`.** Add a `_ =>` arm to exhaustive
  matches; future variants can then be added without another breaking release.
- **`Error::EmptyData` was removed.** A zero-row query returns an empty
  `DataSet` / an empty stream, not an error.
- **`Error::InternalError(String)` was split** into typed `Error::Decode`,
  `Error::Tls` and `Error::Protocol` for decode/TLS/protocol failures.
  `Error::InternalError` remains only for genuinely internal failures.
- **`error::TrinoError` / `TrinoErrorLocation` were removed.** The single Trino
  error type is now `models::QueryError` (its `failure_info` is now optional).
- The top-level `Display` of `Error::Query` is concise
  (`query error [NAME]: message`); the full structured error is reachable via
  `std::error::Error::source()`.

### Logging → tracing

The client now emits [`tracing`](https://docs.rs/tracing) events instead of
`log` records. **If your application only installs a `log` subscriber (e.g.
`env_logger`), you will no longer see the client's logs.** Either install a
`tracing` subscriber:

```rust
tracing_subscriber::fmt().with_env_filter("trino_rust_client=debug").init();
```

or bridge tracing back into `log` with
[`tracing-log`](https://docs.rs/tracing-log). Each `get_all` / `stream` /
`execute` call is wrapped in a span carrying the `query_id`.

### Cargo features

- **The `Trino` feature was removed** (it was unused).
- **The spooling codec dependencies** (`base64`, `zstd`, `lz4`, `flate2`) are no
  longer standalone public features — enable spooling with
  `features = ["spooling"]`.
