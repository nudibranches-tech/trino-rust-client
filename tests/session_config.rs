//! Session configuration that `ClientBuilder` can set must actually reach the
//! wire. Each test asserts the exact header value the coordinator receives.

// Every test here builds a client, which needs a rustls crypto provider — a
// bring-your-own-provider build (`rustls-no-provider` without `rustls-ring`)
// has none.
#![cfg(any(feature = "rustls-aws-lc-rs", feature = "rustls-ring"))]
use serde_json::json;
use trino_rust_client::auth::Auth;
use trino_rust_client::error::Error;
use trino_rust_client::selected_role::{RoleType, SelectedRole};
use trino_rust_client::{client::ClientBuilder, Row, Tz};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// A coordinator that answers one `POST /v1/statement` with a complete,
/// single-page result — enough for `get_all` to finish so the request headers
/// can be inspected.
async fn mock_single_page() -> (MockServer, String, u16) {
    let server = MockServer::start().await;
    let stats = json!({
        "state": "FINISHED", "queued": false, "scheduled": true, "nodes": 1,
        "totalSplits": 1, "queuedSplits": 0, "runningSplits": 0, "completedSplits": 1,
        "cpuTimeMillis": 0, "wallTimeMillis": 0, "queuedTimeMillis": 0,
        "elapsedTimeMillis": 0, "processedRows": 0, "processedBytes": 0,
        "peakMemoryBytes": 0, "spilledBytes": 0
    });
    Mock::given(method("POST"))
        .and(path("/v1/statement"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "q", "infoUri": "http://localhost/ui",
            "columns": [{"name":"n","type":"integer",
                         "typeSignature":{"rawType":"integer","arguments":[]}}],
            "data": [[1]], "stats": stats, "warnings": []
        })))
        .mount(&server)
        .await;

    let uri = server.uri();
    let (host, port) = uri.trim_start_matches("http://").rsplit_once(':').unwrap();
    (server, host.to_string(), port.parse().unwrap())
}

#[tokio::test]
async fn timezone_is_sent() {
    let (server, host, port) = mock_single_page().await;
    let cli = ClientBuilder::new("u", host)
        .port(port)
        .timezone("Europe/Berlin".parse::<Tz>().unwrap())
        .build()
        .unwrap();
    cli.get_all::<Row>("SELECT 1").await.unwrap();

    let reqs = server.received_requests().await.unwrap();
    assert_eq!(
        reqs[0]
            .headers
            .get("x-trino-time-zone")
            .expect("X-Trino-Time-Zone must be sent when a timezone is configured")
            .to_str()
            .unwrap(),
        "Europe/Berlin"
    );
}

#[tokio::test]
async fn timezone_is_absent_by_default() {
    let (server, host, port) = mock_single_page().await;
    let cli = ClientBuilder::new("u", host).port(port).build().unwrap();
    cli.get_all::<Row>("SELECT 1").await.unwrap();

    let reqs = server.received_requests().await.unwrap();
    assert!(
        reqs[0].headers.get("x-trino-time-zone").is_none(),
        "without a configured timezone the coordinator default must apply"
    );
}

#[tokio::test]
async fn role_is_sent_per_catalog() {
    let (server, host, port) = mock_single_page().await;
    let cli = ClientBuilder::new("u", host)
        .port(port)
        .role(
            "hive",
            SelectedRole::new(RoleType::Role, Some("admin".into())),
        )
        .build()
        .unwrap();
    cli.get_all::<Row>("SELECT 1").await.unwrap();

    let reqs = server.received_requests().await.unwrap();
    // `add_header_map` form-urlencodes each entry, so the braces are escaped.
    // Whether a real coordinator accepts this encoding on the *request* side is
    // verified separately — see Task 10, Step 1.
    assert_eq!(
        reqs[0]
            .headers
            .get("x-trino-role")
            .expect("X-Trino-Role must be sent when a role is configured")
            .to_str()
            .unwrap(),
        "hive=ROLE%7Badmin%7D"
    );
}

#[tokio::test]
async fn session_user_overrides_the_trino_user_header() {
    let (server, host, port) = mock_single_page().await;
    let cli = ClientBuilder::new("service-principal", host)
        .port(port)
        .session_user("alice")
        .build()
        .unwrap();
    cli.get_all::<Row>("SELECT 1").await.unwrap();

    let reqs = server.received_requests().await.unwrap();
    assert_eq!(
        reqs[0]
            .headers
            .get("x-trino-user")
            .unwrap()
            .to_str()
            .unwrap(),
        "alice",
        "the statement must run as the impersonated user"
    );
}

#[tokio::test]
async fn trino_user_defaults_to_the_connection_user() {
    let (server, host, port) = mock_single_page().await;
    let cli = ClientBuilder::new("service-principal", host)
        .port(port)
        .build()
        .unwrap();
    cli.get_all::<Row>("SELECT 1").await.unwrap();

    let reqs = server.received_requests().await.unwrap();
    assert_eq!(
        reqs[0]
            .headers
            .get("x-trino-user")
            .unwrap()
            .to_str()
            .unwrap(),
        "service-principal"
    );
}

#[tokio::test]
async fn locale_is_sent() {
    let (server, host, port) = mock_single_page().await;
    let cli = ClientBuilder::new("u", host)
        .port(port)
        .locale("de-DE")
        .build()
        .unwrap();
    cli.get_all::<Row>("SELECT 1").await.unwrap();

    let reqs = server.received_requests().await.unwrap();
    assert_eq!(
        reqs[0]
            .headers
            .get("x-trino-language")
            .expect("X-Trino-Language must be sent when a locale is configured")
            .to_str()
            .unwrap(),
        "de-DE"
    );
}

// ---------------------------------------------------------------------------
// X-Trino-User
//
// Trino reads the header as optional whenever a request carries an
// authenticated identity, and reads one that *disagrees* with that identity as
// an impersonation request. So a client authenticating interactively -- OAuth
// 2.0, where the identity provider decides who you are -- must be able to leave
// it off entirely, rather than inventing a name that would be refused.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn no_user_header_when_the_identity_comes_from_authentication() {
    let (server, host, port) = mock_single_page().await;
    let cli = ClientBuilder::without_user(host)
        .port(port)
        .auth(Auth::new_jwt("token"))
        // The mock server is plain HTTP; the bearer token would otherwise be
        // refused before the request is built.
        .auth_http_insecure(true)
        .build()
        .unwrap();
    cli.get_all::<Row>("SELECT 1").await.unwrap();

    let reqs = server.received_requests().await.unwrap();
    assert!(
        reqs[0].headers.get("x-trino-user").is_none(),
        "X-Trino-User must be omitted so Trino takes the user from the \
         authenticated identity; sending one that disagrees with it is read as \
         an impersonation attempt"
    );
}

#[tokio::test]
async fn session_user_is_sent_without_a_user_of_its_own() {
    let (server, host, port) = mock_single_page().await;
    let cli = ClientBuilder::without_user(host)
        .port(port)
        .auth(Auth::new_jwt("token"))
        .auth_http_insecure(true)
        .session_user("bob")
        .build()
        .unwrap();
    cli.get_all::<Row>("SELECT 1").await.unwrap();

    let reqs = server.received_requests().await.unwrap();
    assert_eq!(
        reqs[0]
            .headers
            .get("x-trino-user")
            .expect("an explicit session user is still impersonation, and is sent")
            .to_str()
            .unwrap(),
        "bob"
    );
}

/// Nothing would establish the identity, and Trino answers `User must be set`.
/// Caught at build time rather than on the first query, where it would surface
/// as an opaque 400.
#[test]
fn a_client_with_neither_a_user_nor_authentication_is_rejected() {
    match ClientBuilder::without_user("localhost").build() {
        Err(Error::MissingUser) => {}
        Err(other) => panic!("expected Error::MissingUser, got {other:?}"),
        Ok(_) => panic!("a client with no user and no authentication must not build"),
    }
}
