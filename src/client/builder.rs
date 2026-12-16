use std::collections::{HashMap, HashSet};
use std::time::Duration;

use chrono_tz::Tz;
use reqwest::header::{HeaderName, HeaderValue};
use tokio::sync::RwLock;

use crate::auth::Auth;
use crate::client::Client;
use crate::error::{Error, Result};
use crate::header::MANAGED_HEADERS;
use crate::proxy::Proxy;
use crate::retry::RetryPolicy;
use crate::selected_role::SelectedRole;
use crate::session::SessionBuilder;
#[cfg(feature = "spooling")]
use crate::spooling::{SegmentFetcher, SpoolingEncoding};
use crate::ssl::{Ssl, TlsVerification};
use crate::transaction::TransactionId;

/// Builder for a [`Client`].
///
/// Start with [`ClientBuilder::new`], chain the setters you need, then call
/// [`build`](ClientBuilder::build).
///
/// ```no_run
/// # use trino_rust_client::client::ClientBuilder;
/// # fn run() -> Result<(), Box<dyn std::error::Error>> {
/// let client = ClientBuilder::new("user", "trino.example.com")
///     .port(8443)
///     .secure(true)
///     .catalog("hive")
///     .schema("default")
///     .build()?;
/// # Ok(()) }
/// ```
pub struct ClientBuilder {
    session: SessionBuilder,
    auth: Option<Auth>,
    auth_http_insecure: bool,
    retry: RetryPolicy,
    ssl: Option<Ssl>,
    proxy: Option<Proxy>,
    tls_verification: TlsVerification,
    #[cfg(feature = "spooling")]
    segment_fetcher: Option<SegmentFetcher>,
    #[cfg(feature = "spooling")]
    max_concurrent_segments: Option<usize>,
}

impl ClientBuilder {
    /// Start building a client for the given Trino `user` and `host`.
    ///
    /// Defaults: port 8080, plain HTTP, no authentication. Use the setters to
    /// change them, then call [`build`](ClientBuilder::build).
    pub fn new(user: impl ToString, host: impl ToString) -> Self {
        Self::from_session(SessionBuilder::new(user, host))
    }

    /// Start building a client that sends no `X-Trino-User`, leaving the user
    /// to be taken from the authenticated identity.
    ///
    /// For interactive OAuth 2.0, where the identity provider decides who you
    /// are: Trino falls back to the authenticated identity when the header is
    /// absent, and reads a header that *disagrees* with it as an impersonation
    /// attempt. Authentication is therefore required —
    /// [`build`](ClientBuilder::build) rejects a client with neither, because
    /// Trino would answer `User must be set`.
    ///
    /// Use [`session_user`](ClientBuilder::session_user) for deliberate
    /// impersonation, which is a different thing: it names somebody to run as
    /// while still authenticating as yourself.
    pub fn without_user(host: impl ToString) -> Self {
        Self::from_session(SessionBuilder::without_user(host))
    }

    fn from_session(builder: SessionBuilder) -> Self {
        Self {
            session: builder,
            auth: None,
            auth_http_insecure: false,
            retry: RetryPolicy::default(),
            ssl: None,
            proxy: None,
            tls_verification: TlsVerification::default(),
            #[cfg(feature = "spooling")]
            segment_fetcher: None,
            #[cfg(feature = "spooling")]
            max_concurrent_segments: None,
        }
    }

    pub fn port(mut self, s: u16) -> Self {
        self.session.port = s;
        self
    }

    pub fn secure(mut self, s: bool) -> Self {
        self.session.secure = s;
        self
    }

    /// How strictly to verify the coordinator's TLS certificate.
    ///
    /// Defaults to [`TlsVerification::Full`].
    ///
    /// ```no_run
    /// # use trino_rust_client::{client::ClientBuilder, TlsVerification};
    /// # fn run() -> Result<(), Box<dyn std::error::Error>> {
    /// let client = ClientBuilder::new("user", "trino.internal")
    ///     .secure(true)
    ///     // The certificate is issued for a name we don't reach it on.
    ///     .tls_verification(TlsVerification::CaOnly)
    ///     .build()?;
    /// # Ok(()) }
    /// ```
    pub fn tls_verification(mut self, v: TlsVerification) -> Self {
        self.tls_verification = v;
        self
    }

    pub fn source(mut self, s: impl ToString) -> Self {
        self.session.source = s.to_string();
        self
    }

    pub fn trace_token(mut self, s: impl ToString) -> Self {
        self.session.trace_token = Some(s.to_string());
        self
    }

    pub fn client_tags(mut self, s: HashSet<String>) -> Self {
        self.session.client_tags = s;
        self
    }

    pub fn client_tag(mut self, s: impl ToString) -> Self {
        self.session.client_tags.insert(s.to_string());
        self
    }

    pub fn client_info(mut self, s: impl ToString) -> Self {
        self.session.client_info = Some(s.to_string());
        self
    }

    pub fn catalog(mut self, s: impl ToString) -> Self {
        self.session.catalog = Some(s.to_string());
        self
    }

    pub fn schema(mut self, s: impl ToString) -> Self {
        self.session.schema = Some(s.to_string());
        self
    }

    pub fn path(mut self, s: impl ToString) -> Self {
        self.session.path = Some(s.to_string());
        self
    }

    /// Set the session time zone, sent as `X-Trino-Time-Zone`.
    ///
    /// Without this the coordinator's own default applies, which determines how
    /// `timestamp with time zone` values are rendered.
    ///
    /// ```no_run
    /// # use trino_rust_client::{client::ClientBuilder, Tz};
    /// # fn run() -> Result<(), Box<dyn std::error::Error>> {
    /// let client = ClientBuilder::new("user", "localhost")
    ///     .timezone("Europe/Berlin".parse::<Tz>()?)
    ///     .build()?;
    /// # Ok(()) }
    /// ```
    pub fn timezone(mut self, tz: Tz) -> Self {
        self.session.timezone = Some(tz);
        self
    }

    /// Replace the whole per-catalog role map, sent as `X-Trino-Role`.
    pub fn roles(mut self, s: HashMap<String, SelectedRole>) -> Self {
        self.session.roles = s;
        self
    }

    /// Select a role for one catalog, sent as `X-Trino-Role`.
    ///
    /// `catalog` is a catalog name, or the special key `"system"` for the system
    /// role. Hive and Iceberg under `sql-standard` security need this; it is also
    /// the only configuration in which `SQLTablePrivileges` returns a row.
    ///
    /// ```no_run
    /// # use trino_rust_client::client::ClientBuilder;
    /// # use trino_rust_client::selected_role::{RoleType, SelectedRole};
    /// # fn run() -> Result<(), Box<dyn std::error::Error>> {
    /// let client = ClientBuilder::new("user", "localhost")
    ///     .role("hive", SelectedRole::new(RoleType::Role, Some("admin".into())))
    ///     .build()?;
    /// # Ok(()) }
    /// ```
    pub fn role(mut self, catalog: impl ToString, role: SelectedRole) -> Self {
        self.session.roles.insert(catalog.to_string(), role);
        self
    }

    /// Run statements as `u` while authenticating as the user given to
    /// [`ClientBuilder::new`] — impersonation, sent as `X-Trino-User`.
    ///
    /// The coordinator only allows this if the authenticating principal holds
    /// the `impersonate` permission for the target user.
    ///
    /// Builder-time only, deliberately: session state (properties, roles,
    /// prepared statements) accumulates on a client, so one client per
    /// impersonated user keeps that state from leaking across identities.
    pub fn session_user(mut self, u: impl ToString) -> Self {
        self.session.session_user = Some(u.to_string());
        self
    }

    /// Set the locale sent as `X-Trino-Language`, e.g. `"de-DE"`.
    pub fn locale(mut self, l: impl ToString) -> Self {
        self.session.locale = Some(l.to_string());
        self
    }

    /// Replace the set of extra client capabilities.
    ///
    /// These are *added* to the capabilities the client always advertises
    /// (`PARAMETRIC_DATETIME` and `PATH`), which cannot be removed: the type
    /// decoder depends on both, and dropping `PARAMETRIC_DATETIME` would change
    /// what the coordinator sends with no diagnostic.
    pub fn client_capabilities(mut self, s: HashSet<String>) -> Self {
        self.session.client_capabilities = s;
        self
    }

    /// Advertise one extra client capability. See
    /// [`client_capabilities`](Self::client_capabilities).
    pub fn client_capability(mut self, s: impl ToString) -> Self {
        self.session.client_capabilities.insert(s.to_string());
        self
    }

    /// Replace the map of extra headers sent on every request.
    ///
    /// Rejected at [`build`](Self::build) time if either name or value is not
    /// valid HTTP, or if a name collides with one the client manages: any
    /// `X-Trino-*` header the protocol uses, plus `Authorization`, `User-Agent`
    /// and `Accept-Encoding`.
    pub fn extra_headers(mut self, s: HashMap<String, String>) -> Self {
        self.session.extra_headers = s;
        self
    }

    /// Send one extra header on every request. See
    /// [`extra_headers`](Self::extra_headers).
    pub fn extra_header(mut self, k: impl ToString, v: impl ToString) -> Self {
        self.session
            .extra_headers
            .insert(k.to_string(), v.to_string());
        self
    }

    pub fn resource_estimates(mut self, s: HashMap<String, String>) -> Self {
        self.session.resource_estimates = s;
        self
    }

    pub fn resource_estimate(mut self, k: impl ToString, v: impl ToString) -> Self {
        self.session
            .resource_estimates
            .insert(k.to_string(), v.to_string());
        self
    }

    pub fn properties(mut self, s: HashMap<String, String>) -> Self {
        self.session.properties = s;
        self
    }

    pub fn property(mut self, k: impl ToString, v: impl ToString) -> Self {
        self.session.properties.insert(k.to_string(), v.to_string());
        self
    }

    pub fn prepared_statements(mut self, s: HashMap<String, String>) -> Self {
        self.session.prepared_statements = s;
        self
    }

    pub fn prepared_statement(mut self, k: impl ToString, v: impl ToString) -> Self {
        self.session
            .prepared_statements
            .insert(k.to_string(), v.to_string());
        self
    }

    pub fn extra_credentials(mut self, s: HashMap<String, String>) -> Self {
        self.session.extra_credentials = s;
        self
    }

    pub fn extra_credential(mut self, k: impl ToString, v: impl ToString) -> Self {
        self.session
            .extra_credentials
            .insert(k.to_string(), v.to_string());
        self
    }

    pub fn transaction_id(mut self, s: TransactionId) -> Self {
        self.session.transaction_id = s;
        self
    }

    pub fn client_request_timeout(mut self, s: Duration) -> Self {
        self.session.client_request_timeout = s;
        self
    }

    pub fn compression_disabled(mut self, s: bool) -> Self {
        self.session.compression_disabled = s;
        self
    }

    /// Fetch spooled segments with `segment_fetcher` instead of the default.
    ///
    /// Its HTTP client is used for every segment and acknowledgement request,
    /// coordinator-hosted ones included, and follows redirects as that client
    /// is configured to. Its retry policy is replaced by the client's
    /// [`retry_policy`](Self::retry_policy) at [`build`](Self::build), so one
    /// policy governs page and segment fetches alike.
    #[cfg(feature = "spooling")]
    pub fn segment_fetcher(mut self, segment_fetcher: SegmentFetcher) -> Self {
        self.segment_fetcher = Some(segment_fetcher);
        self
    }

    #[cfg(feature = "spooling")]
    /// Set the maximum number of concurrent segment fetches
    /// Default is based on available CPU parallelism (minimum 1)
    pub fn max_concurrent_segments(mut self, count: usize) -> Self {
        self.max_concurrent_segments = Some(count);
        self
    }

    #[cfg(feature = "spooling")]
    /// Advertise Trino's spooling protocol to the coordinator using `encoding`.
    ///
    /// Spooling is **opt-in**: without this call the client does not send
    /// `X-Trino-Query-Data-Encoding`, and the coordinator returns rows inline.
    ///
    /// To pick an encoding at runtime, convert first:
    /// `SpoolingEncoding::try_from(s.as_str())?`.
    pub fn spooling_encoding(mut self, encoding: SpoolingEncoding) -> Self {
        self.session.spooling_encoding = Some(encoding);
        self
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////

    pub fn auth(mut self, s: Auth) -> Self {
        self.auth = Some(s);
        self
    }

    pub fn auth_http_insecure(mut self, ahi: bool) -> Self {
        self.auth_http_insecure = ahi;
        self
    }

    pub fn max_attempt(mut self, s: usize) -> Self {
        self.retry.max_retries = s;
        self
    }

    /// Set the full retry/backoff policy for transient failures.
    pub fn retry_policy(mut self, policy: RetryPolicy) -> Self {
        self.retry = policy;
        self
    }

    pub fn ssl(mut self, ssl: Ssl) -> Self {
        self.ssl = Some(ssl);
        self
    }

    /// Route every request through an HTTP proxy.
    ///
    /// ```no_run
    /// # use trino_rust_client::{client::ClientBuilder, Proxy};
    /// # fn run() -> Result<(), Box<dyn std::error::Error>> {
    /// let client = ClientBuilder::new("user", "trino.example.com")
    ///     .proxy(Proxy::all("http://proxy.example.com:3128")?)
    ///     .build()?;
    /// # Ok(()) }
    /// ```
    pub fn proxy(mut self, p: Proxy) -> Self {
        self.proxy = Some(p);
        self
    }

    pub fn build(self) -> Result<Client> {
        crate::tls::prepare_crypto_provider();

        validate_extra_headers(&self.session.extra_headers)?;
        let session = self.session.build()?;
        let retry = self.retry.clone();

        if (self.auth.is_some() && session.url.scheme() == "http") && !self.auth_http_insecure {
            return Err(Error::BasicAuthWithHttp);
        }

        // Omitting `X-Trino-User` only works when something else establishes the
        // identity. Trino's own rule is that the user falls back to the
        // authenticated one, and that a request carrying neither is rejected
        // with `User must be set`, so catch it here rather than on the first
        // query, where it would surface as an opaque 400.
        if session.user.is_none() && session.session_user.is_none() && self.auth.is_none() {
            return Err(Error::MissingUser);
        }

        // The coordinator's client settings, needed twice: for the client
        // itself and, with spooling, for segment requests that go back to the
        // coordinator (see `segment_http_client`).
        let root_cert = self.ssl.as_ref().and_then(|s| s.root_cert.as_ref());
        let coordinator_builder = || -> Result<reqwest::ClientBuilder> {
            let mut client_builder =
                reqwest::ClientBuilder::new().timeout(session.client_request_timeout);

            // A root certificate names *the* trust anchor, so it replaces the
            // platform's roots rather than joining them. Adding to them would leave
            // a caller who pinned a private CA still accepting whatever any public
            // CA issued for the same host, and would make verification depend on
            // what the machine happens to trust.
            //
            // `CaOnly` needs an explicit store for a second reason: under rustls,
            // reqwest refuses to skip hostname verification unless the store was
            // supplied through `tls_certs_only`. Hence its requirement for a root
            // certificate, and the error when it has none.
            if self.tls_verification == TlsVerification::None {
                client_builder = client_builder.tls_danger_accept_invalid_certs(true);
            }
            match (root_cert, self.tls_verification) {
                (Some(root), mode) => {
                    client_builder = client_builder.tls_certs_only([root.0.clone()]);
                    if mode == TlsVerification::CaOnly {
                        client_builder = client_builder.tls_danger_accept_invalid_hostnames(true);
                    }
                }
                (None, TlsVerification::CaOnly) => {
                    return Err(Error::Tls(
                        "TlsVerification::CaOnly requires a root certificate: skipping hostname \
                         verification under rustls replaces the trust store, so the platform's \
                         roots are not available. Supply one with Ssl::root_cert."
                            .to_string(),
                    ));
                }
                // Nothing named, so the platform's roots are the trust store,
                // which is what a publicly issued coordinator certificate needs.
                (None, _) => {}
            }

            if let Some(identity) = self.ssl.as_ref().and_then(|s| s.identity.as_ref()) {
                client_builder = client_builder.identity(identity.0.clone());
            }

            if let Some(proxy) = &self.proxy {
                client_builder = client_builder.proxy(proxy.to_reqwest()?);
            }
            Ok(client_builder)
        };

        let client = coordinator_builder()?.build()?;

        #[cfg(feature = "spooling")]
        let segment_fetcher = {
            let mut fetcher = match self.segment_fetcher {
                Some(fetcher) => fetcher,
                None => {
                    // Segments mostly come from object storage, which the
                    // coordinator's trust settings do not describe.
                    let http = segment_http_client(
                        root_cert,
                        self.tls_verification,
                        self.proxy.as_ref(),
                        session.client_request_timeout,
                    )?;
                    // Requests back to the coordinator itself (the ack URI
                    // always, the segment URI under the proxy retrieval modes
                    // and on the first hop of a storage redirect) keep the
                    // coordinator's TLS settings, client certificate included.
                    // Redirects are followed by the fetcher, one hop at a
                    // time, so each hop gets the client for its own origin.
                    let coordinator = coordinator_builder()?
                        .redirect(reqwest::redirect::Policy::none())
                        .build()?;
                    let mut f =
                        SegmentFetcher::new(http).route_coordinator(coordinator, &session.url);
                    if let Some(max_concurrent) = self.max_concurrent_segments {
                        f = f.with_max_concurrent(max_concurrent);
                    }
                    f
                }
            };
            // Applies to a caller-supplied fetcher too: one policy per client.
            fetcher.set_retry_policy(retry.clone());
            fetcher
        };

        let cli = Client {
            auth: self.auth,
            url: session.url.clone(),
            session: RwLock::new(session),
            client,
            retry,
            #[cfg(feature = "spooling")]
            segment_fetcher,
        };

        Ok(cli)
    }
}

/// The HTTP client the default [`SegmentFetcher`] downloads spooled segments
/// with when they are *not* on the coordinator's origin (requests to the
/// coordinator's own scheme, host and port, such as every ack and proxied
/// segments, use the coordinator's settings instead).
///
/// Such segments are served by object storage (S3, MinIO, GCS, ...) through
/// presigned URLs, or by a worker, so the coordinator's TLS settings cannot
/// be reused as they are:
///
/// - A named root certificate is the coordinator's *whole* trust store, which
///   would leave a publicly issued bucket certificate untrusted. Here it is
///   merged with the platform's roots instead, so both a public-CA endpoint and
///   an in-cluster store signed by the same private CA as the coordinator
///   verify.
/// - [`TlsVerification::CaOnly`] relaxes the hostname check for the
///   coordinator only. Segment hosts always get the full check.
/// - [`TlsVerification::None`] is the caller turning verification off
///   altogether, and still applies.
///
/// The client certificate is not presented to object storage. The proxy and
/// the request timeout carry over. Redirects are not followed by reqwest: the
/// fetcher follows them so each hop gets the client for its own origin.
#[cfg(feature = "spooling")]
fn segment_http_client(
    root_cert: Option<&crate::ssl::Certificate>,
    verification: TlsVerification,
    proxy: Option<&Proxy>,
    timeout: Duration,
) -> Result<reqwest::Client> {
    let base = || -> Result<reqwest::ClientBuilder> {
        let mut builder = reqwest::ClientBuilder::new()
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none());
        if let Some(proxy) = proxy {
            builder = builder.proxy(proxy.to_reqwest()?);
        }
        Ok(builder)
    };

    if verification == TlsVerification::None {
        return Ok(base()?.tls_danger_accept_invalid_certs(true).build()?);
    }
    let Some(root) = root_cert else {
        return Ok(base()?.build()?);
    };
    match base()?.tls_certs_merge([root.0.clone()]).build() {
        Ok(client) => Ok(client),
        // Merging extra roots into the platform verifier is not supported on
        // every target (Android, for one). Platform roots alone still verify a
        // publicly issued segment host.
        Err(e) => {
            tracing::warn!(
                error = %e,
                "cannot add the configured root certificate to the platform trust store \
                 for spooled segment fetches; using the platform roots alone"
            );
            Ok(base()?.build()?)
        }
    }
}

/// Reject extra headers that are malformed or collide with a header the client
/// sets itself, so the failure surfaces at `build` rather than as a duplicated
/// header on every request.
fn validate_extra_headers(headers: &HashMap<String, String>) -> Result<()> {
    for (name, value) in headers {
        HeaderName::try_from(name.as_str())
            .map_err(|_| Error::InvalidHeader(format!("`{name}` is not a valid header name")))?;
        HeaderValue::try_from(value.as_str())
            .map_err(|_| Error::InvalidHeader(format!("`{name}` has a value that is not valid")))?;
        if MANAGED_HEADERS.iter().any(|m| m.eq_ignore_ascii_case(name)) {
            return Err(Error::ReservedHeader(name.clone()));
        }
    }
    Ok(())
}
