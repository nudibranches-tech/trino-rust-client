//! Spooled segments are downloaded from object storage, not from the
//! coordinator, so the coordinator's TLS settings must not decide how a segment
//! host is verified: a named root certificate may not shut out the platform's
//! roots, and `TlsVerification::CaOnly` may not drop the hostname check on a
//! segment host.
//!
//! A real TLS server stands in for object storage. Its certificate
//! (`tests/data/tls/segment_server.pem`, test-only, private key committed next
//! to it) is issued by `segment_ca.pem` for `localhost` only, so reaching it as
//! `127.0.0.1` is a hostname mismatch. The coordinator is a plain-HTTP
//! `wiremock`.

// Building a client needs a rustls crypto provider, which a bare
// `rustls-no-provider` build does not have.
#![cfg(all(
    feature = "spooling",
    any(feature = "rustls-aws-lc-rs", feature = "rustls-ring")
))]

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use serde_json::json;
use trino_rust_client::client::{Client, ClientBuilder};
use trino_rust_client::retry::RetryPolicy;
use trino_rust_client::spooling::SpoolingEncoding;
use trino_rust_client::ssl::Ssl;
use trino_rust_client::{Row, TlsVerification};
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

const SEGMENT_CA: &str = "tests/data/tls/segment_ca.pem";
const SEGMENT_CERT: &str = "tests/data/tls/segment_server.pem";
const SEGMENT_KEY: &str = "tests/data/tls/segment_server.key";

/// What a test server answers: status, extra headers, body.
type Reply = (u16, Vec<(&'static str, String)>, String);
type Handler = Arc<dyn Fn(&str, &str) -> Reply + Send + Sync>;

fn server_config() -> Arc<rustls::ServerConfig> {
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(SEGMENT_CERT)
        .unwrap()
        .map(|c| c.unwrap())
        .collect();
    let key = PrivateKeyDer::from_pem_file(SEGMENT_KEY).unwrap();
    // `ring::default_provider` is deprecated since rustls 0.23.48 but is the
    // one ring constructor across the whole supported rustls range.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    Arc::new(
        rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .unwrap(),
    )
}

/// Serve HTTPS on `listener`, answering each request with `handler(method,
/// path)` and recording `"METHOD /path"` in `log`.
fn serve(listener: TcpListener, handler: Handler, log: Arc<Mutex<Vec<String>>>) {
    let config = server_config();
    std::thread::spawn(move || {
        for tcp in listener.incoming().flatten() {
            let (config, handler, log) = (config.clone(), handler.clone(), log.clone());
            std::thread::spawn(move || {
                let conn = rustls::ServerConnection::new(config).unwrap();
                let mut tls = rustls::StreamOwned::new(conn, tcp);
                // A client that rejects the certificate aborts the handshake
                // here; that is the outcome some tests are waiting for.
                let mut request = Vec::new();
                let mut buf = [0u8; 4096];
                let head_end = loop {
                    if let Some(i) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                        break i + 4;
                    }
                    match tls.read(&mut buf) {
                        Ok(0) | Err(_) => return,
                        Ok(n) => request.extend_from_slice(&buf[..n]),
                    }
                };
                let head = String::from_utf8_lossy(&request[..head_end]).to_string();
                // Drain the request body so closing does not reset the
                // connection under the client.
                let content_length = head
                    .lines()
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse::<usize>().ok())?
                    })
                    .unwrap_or(0);
                while request.len() < head_end + content_length {
                    match tls.read(&mut buf) {
                        Ok(0) | Err(_) => return,
                        Ok(n) => request.extend_from_slice(&buf[..n]),
                    }
                }
                let mut parts = head.split_whitespace();
                let (verb, path) = (parts.next().unwrap_or(""), parts.next().unwrap_or(""));
                log.lock().unwrap().push(format!("{verb} {path}"));
                let (status, headers, body) = handler(verb, path);
                let mut response = format!(
                    "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\n\
                     Content-Length: {}\r\nConnection: close\r\n",
                    body.len()
                );
                for (k, v) in headers {
                    response.push_str(&format!("{k}: {v}\r\n"));
                }
                response.push_str("\r\n");
                response.push_str(&body);
                let _ = tls.write_all(response.as_bytes());
                let _ = tls.flush();
                tls.conn.send_close_notify();
                let _ = tls.flush();
            });
        }
    });
}

fn bind() -> (TcpListener, u16) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    (listener, port)
}

/// Serve `body` as the answer to every HTTPS request, on a fresh port.
fn spawn_segment_server(body: &'static str) -> u16 {
    let (listener, port) = bind();
    serve(
        listener,
        Arc::new(move |_, _| (200, vec![], body.to_string())),
        Arc::default(),
    );
    port
}

/// A coordinator whose only page points at one spooled segment.
async fn coordinator(segment_uri: String) -> MockServer {
    let server = MockServer::start().await;
    let uri = server.uri();
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "q", "infoUri": format!("{uri}/ui"),
            "columns": [{"name": "n", "type": "integer",
                         "typeSignature": {"rawType": "integer", "arguments": []}}],
            "data": {"encoding": "json", "segments": [
                {"type": "spooled", "uri": segment_uri, "metadata": {}}
            ]},
            "warnings": []
        })))
        .mount(&server)
        .await;
    server
}

fn client(server: &MockServer, verification: TlsVerification, root_cert: bool) -> Client {
    let uri = server.uri();
    let (host, port) = uri.trim_start_matches("http://").rsplit_once(':').unwrap();
    let mut builder = ClientBuilder::new("u", host)
        .port(port.parse().unwrap())
        .spooling_encoding(SpoolingEncoding::Json)
        // A certificate failure is not retried, but keep a misjudged one fast.
        .retry_policy(RetryPolicy {
            max_retries: 0,
            ..RetryPolicy::default()
        })
        .tls_verification(verification);
    if root_cert {
        builder = builder.ssl(Ssl::new().root_cert(Ssl::read_pem(&SEGMENT_CA).unwrap()));
    }
    builder.build().unwrap()
}

async fn fetch(verification: TlsVerification, root_cert: bool, segment_host: &str) -> usize {
    let port = spawn_segment_server("[[1],[2]]");
    let server = coordinator(format!("https://{segment_host}:{port}/segments/0")).await;
    let cli = client(&server, verification, root_cert);
    let rows = cli.get_all::<Row>("SELECT n FROM t").await;
    rows.map(|d| d.len())
        .unwrap_or_else(|e| panic!("segment fetch failed: {e:?}"))
}

async fn fetch_err(verification: TlsVerification, root_cert: bool, segment_host: &str) {
    let port = spawn_segment_server("[[1],[2]]");
    let server = coordinator(format!("https://{segment_host}:{port}/segments/0")).await;
    let cli = client(&server, verification, root_cert);
    let res = cli.get_all::<Row>("SELECT n FROM t").await;
    assert!(res.is_err(), "the segment host must be rejected");
}

/// `CaOnly` relaxes the hostname check for the coordinator. Before the segment
/// fetcher had a client of its own it inherited that relaxation, so a segment
/// host presenting any certificate the CA had issued, for any name, was
/// accepted.
#[tokio::test]
async fn ca_only_does_not_relax_segment_hostname_verification() {
    fetch_err(TlsVerification::CaOnly, true, "127.0.0.1").await;
}

/// The named root is still trusted for segments (an in-cluster object store is
/// commonly issued by the same private CA as the coordinator), and the full
/// check passes when the name matches.
#[tokio::test]
async fn the_named_root_is_trusted_for_segments() {
    assert_eq!(fetch(TlsVerification::Full, true, "localhost").await, 2);
    assert_eq!(fetch(TlsVerification::CaOnly, true, "localhost").await, 2);
}

/// Without a named root, the segment host is checked against the platform's
/// roots, which do not include this test CA.
#[tokio::test]
async fn a_private_segment_ca_needs_a_root_certificate() {
    fetch_err(TlsVerification::Full, false, "localhost").await;
}

/// `None` turns verification off altogether, segments included.
#[tokio::test]
async fn no_verification_applies_to_segments_too() {
    assert_eq!(fetch(TlsVerification::None, false, "127.0.0.1").await, 2);
}

/// A TLS coordinator reached as `127.0.0.1`, which its certificate (issued for
/// `localhost`) does not name, so only `CaOnly` accepts it. Its one page
/// points at `segment_uri`; it serves `/v1/spooled/download/x` itself, or
/// redirects it to `redirect_to`, and acknowledges `/v1/spooled/ack/x`.
fn tls_coordinator(redirect_to: Option<String>) -> (u16, Arc<Mutex<Vec<String>>>) {
    let (listener, port) = bind();
    let base = format!("https://127.0.0.1:{port}");
    let log = Arc::new(Mutex::new(Vec::new()));
    let handler: Handler = Arc::new(move |verb, path| match (verb, path) {
        ("POST", "/v1/statement") => (
            200,
            vec![],
            json!({
                "id": "q", "infoUri": format!("{base}/ui"),
                "columns": [{"name": "n", "type": "integer",
                             "typeSignature": {"rawType": "integer", "arguments": []}}],
                "data": {"encoding": "json", "segments": [
                    {"type": "spooled", "uri": format!("{base}/v1/spooled/download/x"),
                     "ackUri": format!("{base}/v1/spooled/ack/x"), "metadata": {}}
                ]},
                "warnings": []
            })
            .to_string(),
        ),
        ("GET", "/v1/spooled/download/x") => match &redirect_to {
            Some(to) => (303, vec![("Location", to.clone())], String::new()),
            None => (200, vec![], "[[1],[2]]".to_string()),
        },
        ("GET", "/v1/spooled/ack/x") => (200, vec![], String::new()),
        _ => (404, vec![], String::new()),
    });
    serve(listener, handler, log.clone());
    (port, log)
}

fn ca_only_client(port: u16) -> Client {
    ClientBuilder::new("u", "127.0.0.1")
        .port(port)
        .secure(true)
        .spooling_encoding(SpoolingEncoding::Json)
        .retry_policy(RetryPolicy {
            max_retries: 0,
            ..RetryPolicy::default()
        })
        .ssl(Ssl::new().root_cert(Ssl::read_pem(&SEGMENT_CA).unwrap()))
        .tls_verification(TlsVerification::CaOnly)
        .build()
        .unwrap()
}

/// Under the proxy retrieval modes the segment is served by the coordinator,
/// and the ack always goes there: both must use the coordinator's TLS
/// settings, `CaOnly` included, or a `CaOnly` client could never read a
/// proxied segment and every ack would fail.
#[tokio::test]
async fn coordinator_hosted_segments_and_acks_use_the_coordinator_settings() {
    let (port, log) = tls_coordinator(None);
    let cli = ca_only_client(port);

    let rows = cli.get_all::<Row>("SELECT n FROM t").await.unwrap();
    assert_eq!(rows.len(), 2);

    // The ack is fire-and-forget only in the sense that its failure is
    // logged; it is awaited before the page is returned.
    let log = log.lock().unwrap().clone();
    assert!(
        log.contains(&"GET /v1/spooled/ack/x".to_string()),
        "the ack must reach the coordinator, got {log:?}"
    );
}

/// `COORDINATOR_STORAGE_REDIRECT`: the first hop is the coordinator (its
/// settings), the redirect target is object storage (full verification).
#[tokio::test]
async fn a_storage_redirect_switches_to_the_segment_settings() {
    let storage = spawn_segment_server("[[1],[2]]");

    // Storage named as its certificate says: verifies, rows arrive.
    let (port, _) = tls_coordinator(Some(format!("https://localhost:{storage}/s/0")));
    let rows = ca_only_client(port).get_all::<Row>("SELECT n FROM t").await;
    assert_eq!(rows.unwrap().len(), 2);

    // Storage reached under a name its certificate lacks: the coordinator's
    // `CaOnly` must not carry over to the redirect target.
    let (port, _) = tls_coordinator(Some(format!("https://127.0.0.1:{storage}/s/0")));
    let res = ca_only_client(port).get_all::<Row>("SELECT n FROM t").await;
    assert!(res.is_err(), "the redirected hop must verify the hostname");
}
