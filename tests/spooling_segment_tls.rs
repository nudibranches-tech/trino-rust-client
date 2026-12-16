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
use std::sync::Arc;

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

/// Serve `body` as the answer to every HTTPS request, on a fresh port.
fn spawn_segment_server(body: &'static str) -> u16 {
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(SEGMENT_CERT)
        .unwrap()
        .map(|c| c.unwrap())
        .collect();
    let key = PrivateKeyDer::from_pem_file(SEGMENT_KEY).unwrap();
    // `ring::default_provider` is deprecated since rustls 0.23.48 but is the
    // one ring constructor across the whole supported rustls range.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = Arc::new(
        rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .unwrap(),
    );

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for tcp in listener.incoming().flatten() {
            let config = config.clone();
            std::thread::spawn(move || {
                let conn = rustls::ServerConnection::new(config).unwrap();
                let mut tls = rustls::StreamOwned::new(conn, tcp);
                // A client that rejects the certificate aborts the handshake
                // here; that is the outcome some tests are waiting for.
                let mut request = Vec::new();
                let mut buf = [0u8; 1024];
                while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                    match tls.read(&mut buf) {
                        Ok(0) | Err(_) => return,
                        Ok(n) => request.extend_from_slice(&buf[..n]),
                    }
                }
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = tls.write_all(response.as_bytes());
                let _ = tls.flush();
                tls.conn.send_close_notify();
                let _ = tls.flush();
            });
        }
    });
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
