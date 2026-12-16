// Every test here builds a client, which needs a rustls crypto provider — a
// bring-your-own-provider build (`rustls-no-provider` without `rustls-ring`)
// has none.
#![cfg(any(feature = "rustls-aws-lc-rs", feature = "rustls-ring"))]

use std::fs;

use futures::StreamExt;
use serde_json::{json, Value};
use trino_rust_client::{client::ClientBuilder, Row};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn read_fixture(name: &str) -> Value {
    serde_json::from_str(&fs::read_to_string(format!("tests/data/models/{}", name)).unwrap())
        .unwrap()
}

async fn make_mock_server() -> (MockServer, String, u16) {
    let server = MockServer::start().await;
    let uri = server.uri();
    let host_port = uri.trim_start_matches("http://");
    let (host, port_str) = host_port.rsplit_once(':').unwrap();
    let port: u16 = port_str.parse().unwrap();
    (server, host.to_string(), port)
}

fn client(host: String, port: u16) -> trino_rust_client::client::Client {
    ClientBuilder::new("test_user", host)
        .port(port)
        .build()
        .unwrap()
}

async fn mount(server: &MockServer, verb: &str, p: &str, body: Value) {
    let m = if verb == "POST" {
        Mock::given(method("POST")).and(path("/v1/statement".to_string()))
    } else {
        Mock::given(method("GET")).and(path(p.to_string()))
    };
    m.respond_with(ResponseTemplate::new(200).set_body_json(body))
        .mount(server)
        .await;
}

/// Three-page lifecycle: QUEUED -> 2 rows -> 1 row (finished). Total 3 rows.
async fn mount_paged_result(server: &MockServer) {
    let uri = server.uri();
    let finished = read_fixture("query_result_finished");
    let columns = finished["columns"].clone();
    let row = finished["data"][0].clone();
    let stats = finished["stats"].clone();

    mount(
        server,
        "POST",
        "",
        json!({
            "id": "q", "infoUri": format!("{uri}/ui"),
            "nextUri": format!("{uri}/v1/statement/q/1"),
            "stats": stats.clone(), "warnings": []
        }),
    )
    .await;
    mount(
        server,
        "GET",
        "/v1/statement/q/1",
        json!({
            "id": "q", "infoUri": format!("{uri}/ui"),
            "nextUri": format!("{uri}/v1/statement/q/2"),
            "columns": columns, "data": [row.clone(), row.clone()],
            "stats": stats.clone(), "warnings": []
        }),
    )
    .await;
    mount(
        server,
        "GET",
        "/v1/statement/q/2",
        json!({
            "id": "q", "infoUri": format!("{uri}/ui"),
            "columns": finished["columns"].clone(), "data": [row],
            "stats": stats, "warnings": []
        }),
    )
    .await;
}

#[tokio::test]
async fn test_stream_yields_rows_across_pages() {
    let (server, host, port) = make_mock_server().await;
    mount_paged_result(&server).await;

    let cli = client(host, port);
    let mut stream = cli
        .stream::<Row>("SELECT * FROM t")
        .await
        .expect("stream creation should resolve the schema");

    // Schema is available up front, before any row is pulled.
    assert_eq!(stream.columns().len(), 6, "schema resolved up front");
    assert_eq!(stream.columns()[0].name, "a");

    let mut rows = Vec::new();
    while let Some(item) = stream.next().await {
        rows.push(item.expect("stream item should be Ok"));
    }
    assert_eq!(rows.len(), 3, "expected 3 rows streamed across 3 pages");
}

// A RowStream must be `Send` so it can be held across `.await` inside a
// spawned task (a very common pattern in async services). This test would fail
// to compile if the inner boxed stream were not `Send`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_stream_is_send_and_spawnable() {
    let (server, host, port) = make_mock_server().await;
    mount_paged_result(&server).await;

    let count = tokio::spawn(async move {
        let cli = client(host, port);
        let mut stream = cli.stream::<Row>("SELECT * FROM t").await.unwrap();
        let mut n = 0usize;
        while let Some(item) = stream.next().await {
            item.unwrap();
            n += 1;
        }
        n
    })
    .await
    .unwrap();

    assert_eq!(
        count, 3,
        "streaming inside a spawned task should yield 3 rows"
    );
}

#[tokio::test]
async fn test_stream_empty_result_set() {
    let (server, host, port) = make_mock_server().await;
    let uri = server.uri();
    let finished = read_fixture("query_result_finished");
    let stats = finished["stats"].clone();

    mount(
        &server,
        "POST",
        "",
        json!({
            "id": "e", "infoUri": format!("{uri}/ui"),
            "nextUri": format!("{uri}/v1/statement/e/1"),
            "stats": stats.clone(), "warnings": []
        }),
    )
    .await;
    // Finished page with schema but zero rows and no nextUri.
    mount(
        &server,
        "GET",
        "/v1/statement/e/1",
        json!({
            "id": "e", "infoUri": format!("{uri}/ui"),
            "columns": finished["columns"].clone(),
            "stats": stats, "warnings": []
        }),
    )
    .await;

    let cli = client(host, port);
    let mut stream = cli
        .stream::<Row>("SELECT * FROM t WHERE 1=0")
        .await
        .expect("empty result must still resolve a schema");

    assert_eq!(stream.columns().len(), 6, "schema preserved for zero rows");
    let mut count = 0;
    while let Some(item) = stream.next().await {
        item.expect("no error expected");
        count += 1;
    }
    assert_eq!(count, 0, "no rows for an empty result set");
}

// The streaming + spooling combination is the highest-value path (large
// results). Exercise it end-to-end with inline segments (no object storage
// needed): the stream must resolve the schema and decode spooled rows.
#[cfg(feature = "spooling")]
#[tokio::test]
async fn test_stream_spooled_inline_segments() {
    use trino_rust_client::Trino;

    #[derive(Trino, Debug, serde::Deserialize, serde::Serialize)]
    struct SpooledRecord {
        id: i64,
        name: String,
    }

    let (server, host, port) = make_mock_server().await;
    let uri = server.uri();
    let stats = read_fixture("query_result_finished")["stats"].clone();

    mount(
        &server,
        "POST",
        "",
        json!({
            "id": "s", "infoUri": format!("{uri}/ui"),
            "nextUri": format!("{uri}/v1/statement/s/1"),
            "stats": stats.clone(), "warnings": []
        }),
    )
    .await;
    // Spooled page with two inline JSON segments in Trino's native row-array
    // format: [[1,"alice"]] and [[2,"bob"]] (base64-encoded).
    mount(
        &server,
        "GET",
        "/v1/statement/s/1",
        json!({
            "id": "s", "infoUri": format!("{uri}/ui"),
            "columns": [
                { "name": "id", "type": "bigint", "typeSignature": { "rawType": "bigint", "arguments": [] } },
                { "name": "name", "type": "varchar", "typeSignature": { "rawType": "varchar", "arguments": [] } }
            ],
            "data": {
                "encoding": "json",
                "segments": [
                    { "type": "inline", "data": "W1sxLCJhbGljZSJdXQ==", "metadata": {} },
                    { "type": "inline", "data": "W1syLCJib2IiXV0=", "metadata": {} }
                ]
            },
            "stats": stats, "warnings": []
        }),
    )
    .await;

    let cli = client(host, port);
    let mut stream = cli
        .stream::<SpooledRecord>("SELECT id, name FROM t")
        .await
        .expect("schema resolves for the spooled result");

    assert_eq!(
        stream.columns().len(),
        2,
        "spooled schema resolved up front"
    );

    let mut rows = Vec::new();
    while let Some(item) = stream.next().await {
        rows.push(item.expect("spooled row should decode"));
    }
    assert_eq!(rows.len(), 2, "two spooled rows streamed");
    assert_eq!(rows[0].id, 1);
    assert_eq!(rows[0].name, "alice");
    assert_eq!(rows[1].id, 2);
    assert_eq!(rows[1].name, "bob");
}

#[tokio::test]
async fn test_stream_surfaces_mid_stream_error() {
    let (server, host, port) = make_mock_server().await;
    let uri = server.uri();
    let finished = read_fixture("query_result_finished");
    let stats = finished["stats"].clone();
    let row = finished["data"][0].clone();

    mount(
        &server,
        "POST",
        "",
        json!({
            "id": "x", "infoUri": format!("{uri}/ui"),
            "nextUri": format!("{uri}/v1/statement/x/1"),
            "stats": stats.clone(), "warnings": []
        }),
    )
    .await;
    // Page with schema + 2 rows, then a link to a failing page.
    mount(
        &server,
        "GET",
        "/v1/statement/x/1",
        json!({
            "id": "x", "infoUri": format!("{uri}/ui"),
            "nextUri": format!("{uri}/v1/statement/x/2"),
            "columns": finished["columns"].clone(), "data": [row.clone(), row],
            "stats": stats, "warnings": []
        }),
    )
    .await;
    // Error page (carried inside a 200, as Trino does).
    mount(
        &server,
        "GET",
        "/v1/statement/x/2",
        read_fixture("query_result_failed"),
    )
    .await;

    let cli = client(host, port);
    let mut stream = cli
        .stream::<Row>("SELECT * FROM t")
        .await
        .expect("schema resolves before the failing page");

    let mut oks = 0;
    let mut err = None;
    while let Some(item) = stream.next().await {
        match item {
            Ok(_) => oks += 1,
            Err(e) => {
                err = Some(e);
                break;
            }
        }
    }
    assert_eq!(oks, 2, "two rows should stream before the error");

    // The failure must surface as a structured Error::Query the caller can
    // inspect (error_name / error_code), not an opaque string.
    match err.expect("the failing page must surface as an Err item") {
        trino_rust_client::error::Error::Query(q) => {
            assert_eq!(q.error_name, "SYNTAX_ERROR");
            assert_eq!(q.error_code, 1);
        }
        other => panic!("expected Error::Query, got {other:?}"),
    }
}

// Dropping a RowStream before the query finishes must best-effort cancel the
// query on the coordinator (fire-and-forget DELETE /v1/query/{id}).
#[tokio::test]
async fn test_stream_cancels_query_on_early_drop() {
    use std::time::Duration;

    let (server, host, port) = make_mock_server().await;
    let uri = server.uri();
    let finished = read_fixture("query_result_finished");
    let stats = finished["stats"].clone();
    let row = finished["data"][0].clone();

    mount(
        &server,
        "POST",
        "",
        json!({
            "id": "c", "infoUri": format!("{uri}/ui"),
            "nextUri": format!("{uri}/v1/statement/c/1"),
            "stats": stats.clone(), "warnings": []
        }),
    )
    .await;
    // Schema + 2 rows + a link to a further page that we never fetch (we drop first).
    mount(
        &server,
        "GET",
        "/v1/statement/c/1",
        json!({
            "id": "c", "infoUri": format!("{uri}/ui"),
            "nextUri": format!("{uri}/v1/statement/c/2"),
            "columns": finished["columns"].clone(), "data": [row.clone(), row],
            "stats": stats, "warnings": []
        }),
    )
    .await;
    // Cancellation endpoint.
    Mock::given(method("DELETE"))
        .and(path("/v1/query/c"))
        .respond_with(ResponseTemplate::new(204))
        .mount(&server)
        .await;

    let cli = client(host, port);
    {
        let mut stream = cli.stream::<Row>("SELECT * FROM t").await.unwrap();
        // Pull a single row, leaving the query unfinished, then drop the stream.
        let _first = stream.next().await.expect("one row").expect("ok");
    } // <- RowStream dropped here, mid-stream

    // The cancel runs on a spawned fire-and-forget task; poll the mock for it.
    let mut cancelled = false;
    for _ in 0..40 {
        let reqs = server.received_requests().await.unwrap_or_default();
        if reqs.iter().any(|r| r.url.path() == "/v1/query/c") {
            cancelled = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        cancelled,
        "dropping an unfinished RowStream should cancel the query"
    );
}

// The drop-time DELETE carries the same session headers as an explicit
// `cancel`: a gateway that routes or authorises on an extra header, or on
// `X-Trino-User`, must not reject it.
#[tokio::test]
async fn test_drop_cancel_sends_session_headers() {
    use std::time::Duration;

    let (server, host, port) = make_mock_server().await;
    let uri = server.uri();
    let finished = read_fixture("query_result_finished");
    let stats = finished["stats"].clone();
    let row = finished["data"][0].clone();

    mount(
        &server,
        "POST",
        "",
        json!({
            "id": "c", "infoUri": format!("{uri}/ui"),
            "nextUri": format!("{uri}/v1/statement/c/1"),
            "stats": stats.clone(), "warnings": []
        }),
    )
    .await;
    // Schema + 2 rows + a link to a further page that we never fetch (we drop first).
    mount(
        &server,
        "GET",
        "/v1/statement/c/1",
        json!({
            "id": "c", "infoUri": format!("{uri}/ui"),
            "nextUri": format!("{uri}/v1/statement/c/2"),
            "columns": finished["columns"].clone(), "data": [row.clone(), row],
            "stats": stats, "warnings": []
        }),
    )
    .await;
    // Cancellation endpoint.
    Mock::given(method("DELETE"))
        .and(path("/v1/query/c"))
        .respond_with(ResponseTemplate::new(204))
        .mount(&server)
        .await;

    let cli = ClientBuilder::new("alice", host)
        .port(port)
        .extra_header("X-Gateway-Tenant", "acme")
        .build()
        .unwrap();
    {
        let mut stream = cli.stream::<Row>("SELECT * FROM t").await.unwrap();
        // Pull a single row, leaving the query unfinished, then drop the stream.
        let _first = stream.next().await.expect("one row").expect("ok");
    } // <- RowStream dropped here, mid-stream

    // The cancel runs on a spawned fire-and-forget task; poll the mock for it.
    let mut delete = None;
    for _ in 0..40 {
        let reqs = server.received_requests().await.unwrap_or_default();
        if let Some(r) = reqs.into_iter().find(|r| r.url.path() == "/v1/query/c") {
            delete = Some(r);
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let delete = delete.expect("dropping an unfinished RowStream should cancel the query");
    let header = |name: &str| {
        delete
            .headers
            .get(name)
            .map(|v| v.to_str().unwrap().to_string())
    };
    assert_eq!(header("x-gateway-tenant").as_deref(), Some("acme"));
    assert_eq!(header("x-trino-user").as_deref(), Some("alice"));
}

#[tokio::test]
async fn stream_exposes_query_id() {
    let (server, host, port) = make_mock_server().await;
    mount_paged_result(&server).await;
    let cli = client(host, port);

    let stream = cli.stream::<Row>("SELECT * FROM t").await.unwrap();
    assert_eq!(stream.query_id(), "q");
}

#[tokio::test]
async fn stream_cancel_issues_delete() {
    let (server, host, port) = make_mock_server().await;
    mount_paged_result(&server).await;
    Mock::given(method("DELETE"))
        .and(path("/v1/query/q"))
        .respond_with(ResponseTemplate::new(204))
        .mount(&server)
        .await;
    let cli = client(host, port);

    let mut stream = cli.stream::<Row>("SELECT * FROM t").await.unwrap();
    let _ = stream.next().await;
    stream.cancel().await.expect("cancel should succeed");

    let deletes = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.method == wiremock::http::Method::DELETE)
        .count();
    assert_eq!(deletes, 1, "cancel must fire exactly one DELETE");
}

/// `RowStream::cancel` must behave like `QueryPager::cancel`: an expired OAuth2
/// token is refreshed and the cancel succeeds. It used to build a detached
/// request that could only use a cached token, so it returned 401 instead.
#[tokio::test]
async fn stream_cancel_reauthenticates_on_expired_token() {
    use std::sync::Arc;
    use trino_rust_client::auth::{Auth, RedirectHandler};
    use trino_rust_client::error::Result as TrinoResult;

    struct NoopHandler;
    impl RedirectHandler for NoopHandler {
        fn redirect(&self, _url: &str) -> TrinoResult<()> {
            Ok(())
        }
    }

    let (server, host, port) = make_mock_server().await;
    let uri = server.uri();
    mount_paged_result(&server).await;

    // The cancel DELETE rejects the stale token once, then accepts the fresh one.
    Mock::given(method("DELETE"))
        .and(path("/v1/query/q"))
        .respond_with(
            ResponseTemplate::new(401).append_header(
                "WWW-Authenticate",
                format!(
                    r#"Bearer x_redirect_server="{uri}/redirect", x_token_server="{uri}/token""#
                )
                .as_str(),
            ),
        )
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/v1/query/q"))
        .respond_with(ResponseTemplate::new(204))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "token": "fresh-token" })))
        .mount(&server)
        .await;

    let client = ClientBuilder::new("user", host)
        .port(port)
        .auth(Auth::new_oauth2_with_handler(Arc::new(NoopHandler)))
        .auth_http_insecure(true)
        .build()
        .unwrap();

    let mut rows = client.stream::<Row>("SELECT 1").await.unwrap();
    let _ = rows.next().await;
    rows.cancel()
        .await
        .expect("cancel must re-authenticate and succeed");
}
