use std::collections::HashMap;
use std::io::Read;
use std::thread;

use crate::client::need_retry_fetch;
use crate::error::{Error, Result};
use crate::retry::RetryPolicy;
use crate::spooling::segment::Segment;
use crate::spooling::segment::Segment::Inlined;
use backon::Retryable;
use base64::{engine::general_purpose, Engine as _};
use flate2::read::GzDecoder;
use futures::stream::{self, StreamExt};
use reqwest::Client;

/// Strip the query string from a segment URI before it reaches a log line or an
/// error message.
///
/// Spooled segment URIs are presigned: the query carries `X-Amz-Signature` (or
/// the equivalent for another object store), which is a bearer credential for
/// that object until it expires. Anyone who can read the log can fetch the
/// segment. The path alone still identifies which segment failed.
fn redact_uri(uri: &str) -> String {
    match uri.split_once('?') {
        Some((base, _)) => format!("{base}?<redacted>"),
        None => uri.to_string(),
    }
}

/// `reqwest` embeds the request URL in its `Display`, so a failed segment fetch
/// would print the presigned query string. Swap it for the redacted form —
/// dropping the URL entirely if it will not parse — while keeping the error
/// class intact, which the retry predicate depends on.
fn redact_reqwest_url(e: reqwest::Error) -> Error {
    match e.url().cloned() {
        Some(mut url) => {
            url.set_query(Some("redacted"));
            Error::from(e.with_url(url))
        }
        None => Error::from(e),
    }
}

/// Retry predicate for one spooled segment download.
///
/// [`need_retry_fetch`] plus a body that failed to arrive in full: a segment
/// download is an idempotent GET, and reqwest reports a connection dropped
/// mid-body as a decode/body error. Nothing here decodes JSON from the
/// response, so such an error is always a transport failure, never bad data.
fn need_retry_segment(e: &Error) -> bool {
    need_retry_fetch(e) || matches!(e, Error::HttpError(r) if r.is_body() || r.is_decode())
}

// Default maximum number of concurrent segment fetches based on CPU count
fn default_max_concurrent_segments() -> usize {
    thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(5)
        .max(1)
}

/// One fetched segment: its bytes as they arrived, still in the page's encoding,
/// with the size they decompress to.
///
/// The two travel together because the `json+lz4` decoder needs the size and the
/// decoding happens after the fetch, by which point the [`Segment`] and its
/// metadata are gone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentBytes {
    /// The segment's bytes, base64-decoded for an inline segment and downloaded
    /// for a spooled one, in both cases still compressed if the page's encoding
    /// says so.
    pub data: Vec<u8>,
    /// `uncompressedSize` from the segment metadata, when the coordinator sent
    /// it. Trino sends it for every segment under a compressed encoding.
    pub uncompressed_size: Option<usize>,
}

/// How many redirects a segment download follows before giving up. Trino
/// issues at most one (to a worker or to object storage).
const MAX_SEGMENT_REDIRECTS: usize = 5;

/// The coordinator's own client, for segment and acknowledgement URIs that
/// point back at the coordinator.
#[derive(Clone)]
struct CoordinatorRoute {
    client: Client,
    origin: url::Origin,
}

// Fetcher for segments with the spooling protocol
pub struct SegmentFetcher {
    http_client: Client,
    /// Set for the fetcher [`ClientBuilder`](crate::client::ClientBuilder)
    /// builds by default. Both clients then leave redirects to the fetcher,
    /// so every hop is sent with the client for its own origin.
    coordinator: Option<CoordinatorRoute>,
    max_concurrent_segments: usize,
    retry: RetryPolicy,
}

// Fetcher for segments
impl SegmentFetcher {
    pub fn new(http_client: Client) -> Self {
        Self {
            http_client,
            coordinator: None,
            max_concurrent_segments: default_max_concurrent_segments(),
            retry: RetryPolicy::default(),
        }
    }

    /// Send requests whose origin (scheme, host, port) is the coordinator's
    /// through `client`, and follow redirects here rather than in reqwest.
    ///
    /// Trino's `ackUri` always points at the coordinator, and so does the
    /// segment `uri` under the `COORDINATOR_PROXY` and `WORKER_PROXY`
    /// retrieval modes and on the first hop of `COORDINATOR_STORAGE_REDIRECT`.
    /// Those requests need the coordinator's TLS settings (a pinned root,
    /// `CaOnly`, the client certificate); object storage needs the platform's
    /// roots. Both clients must be built with
    /// [`redirect::Policy::none`](reqwest::redirect::Policy::none).
    pub(crate) fn route_coordinator(mut self, client: Client, coordinator_url: &url::Url) -> Self {
        self.coordinator = Some(CoordinatorRoute {
            client,
            origin: coordinator_url.origin(),
        });
        self
    }

    /// The client for a request to `url`.
    fn client_for(&self, url: &url::Url) -> &Client {
        match &self.coordinator {
            Some(route) if url.origin() == route.origin => &route.client,
            _ => &self.http_client,
        }
    }

    /// Adopt the owning client's retry policy. One policy governs both the
    /// coordinator page fetch and the segment fetches behind it.
    pub(crate) fn set_retry_policy(&mut self, policy: RetryPolicy) {
        self.retry = policy;
    }

    /// Configure the maximum number of concurrent segment fetches
    /// Default is based on available CPU parallelism (minimum 1)
    pub fn with_max_concurrent(mut self, count: usize) -> Self {
        self.max_concurrent_segments = count.max(1);
        self
    }

    /// Fetch a single segment and return the decoded data
    pub async fn fetch_segment(&self, segment: &Segment) -> Result<SegmentBytes> {
        let uncompressed_size = match segment {
            Inlined { metadata, .. } | Segment::Spooled { metadata, .. } => metadata
                .uncompressed_size()
                .and_then(|size| usize::try_from(size).ok()),
        };
        let data = match segment {
            Inlined { data, .. } => self.fetch_inline_segment(data).await?,
            Segment::Spooled {
                uri,
                ack_uri,
                headers,
                ..
            } => {
                // Retry per segment, not per batch: a batch-level retry would
                // re-fetch and re-ack every sibling segment on one failure.
                let fetch = || async { self.fetch_spooled_segment(uri, headers.as_ref()).await };
                let data = fetch
                    .retry(self.retry.backoff())
                    .when(need_retry_segment)
                    .await?;

                // Acknowledgement is best-effort and deliberately not retried.
                if let Some(ack) = ack_uri {
                    if let Err(e) = self.acknowledge_segment(ack, headers.as_ref()).await {
                        tracing::warn!("Failed to acknowledge segment {}: {}", redact_uri(ack), e);
                    }
                }

                data
            }
        };

        Ok(SegmentBytes {
            data,
            uncompressed_size,
        })
    }

    /// Fetch multiple segments with controlled concurrency
    /// Uses buffered concurrency to limit the number of concurrent fetches
    pub async fn fetch_segments(&self, segments: Vec<Segment>) -> Result<Vec<SegmentBytes>> {
        tracing::debug!(
            "Fetching {} segments with max concurrency of {}",
            segments.len(),
            self.max_concurrent_segments
        );

        let results: Vec<Result<SegmentBytes>> = stream::iter(segments.into_iter().enumerate())
            .map(|(idx, segment)| async move {
                // Keep the error class intact — callers match on
                // `HttpNotOk`/`HttpError` to tell an expired presigned URL from
                // a transient outage. The segment index goes to the log rather
                // than into the error type.
                self.fetch_segment(&segment).await.inspect_err(|e| {
                    let uri = match &segment {
                        Inlined { .. } => "inline".to_string(),
                        Segment::Spooled { uri, .. } => uri.clone(),
                    };
                    tracing::warn!(
                        "Failed to fetch segment #{} ({}): {}",
                        idx,
                        redact_uri(&uri),
                        e
                    );
                })
            })
            .buffered(self.max_concurrent_segments)
            .collect()
            .await;

        // Collect results, returning early on first error
        results.into_iter().collect()
    }

    // Fetch an inline segment
    async fn fetch_inline_segment(&self, data: &str) -> Result<Vec<u8>> {
        general_purpose::STANDARD
            .decode(data)
            .map_err(|e| Error::Decode(format!("Base64 decode failed: {}", e)))
    }

    // Fetch a spooled segment (official Trino format)
    // Supports optional ackUri and headers fields
    async fn fetch_spooled_segment(
        &self,
        uri: &str,
        headers: Option<&HashMap<String, Vec<String>>>,
    ) -> Result<Vec<u8>> {
        tracing::debug!("Fetching spooled segment from: {}", redact_uri(uri));

        // NOTE: For local Docker testing, the client must be able to resolve
        // the storage hostname (e.g., 'minio') used in the URI. In production,
        // clients and Trino should share the same network view of storage endpoints.
        let response = self.send_following_redirects(uri, headers).await?;

        // Check status
        if !response.status().is_success() {
            return Err(Error::HttpNotOk(
                response.status(),
                format!("Failed to fetch segment from {}", redact_uri(uri)),
            ));
        }

        // Detect Content-Encoding from response headers
        let content_encoding = response
            .headers()
            .get("content-encoding")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string())
            .unwrap_or_else(|| "identity".to_string());

        tracing::debug!(
            "Remote segment Content-Encoding: {} from {}",
            content_encoding,
            redact_uri(uri)
        );

        // Get response body
        // reqwest attaches the request URL to a body error too, so redact it
        // like the send error above, and keep it an `HttpError` so a body cut
        // short by the network is retried (see `need_retry_segment`).
        let compressed_data = response.bytes().await.map_err(redact_reqwest_url)?;

        // Decompress based on Content-Encoding header
        let decompressed_data = match content_encoding.to_lowercase().as_str() {
            "gzip" => {
                tracing::debug!("Decompressing gzip content");
                decompress_gzip(&compressed_data)?
            }
            "identity" | "" => compressed_data.to_vec(),
            other => {
                tracing::warn!(
                    "Unknown Content-Encoding '{}', treating as uncompressed",
                    other
                );
                compressed_data.to_vec()
            }
        };

        tracing::info!(
            "Successfully fetched remote spooled segment: {} bytes",
            decompressed_data.len()
        );

        Ok(decompressed_data)
    }

    /// GET `uri` with the segment's headers. With a coordinator route, each
    /// redirect hop is re-sent with the client for its own origin (and the
    /// same segment headers, as Trino's Java client does); without one,
    /// reqwest follows redirects itself.
    async fn send_following_redirects(
        &self,
        uri: &str,
        headers: Option<&HashMap<String, Vec<String>>>,
    ) -> Result<reqwest::Response> {
        let mut url = url::Url::parse(uri).map_err(|e| {
            Error::Protocol(format!("invalid segment URI {}: {e}", redact_uri(uri)))
        })?;
        for _ in 0..=MAX_SEGMENT_REDIRECTS {
            let mut request = self.client_for(&url).get(url.clone());
            if let Some(headers_map) = headers {
                for (key, values) in headers_map {
                    for value in values {
                        request = request.header(key, value);
                    }
                }
            }
            // Keep the reqwest error class intact: the retry predicate matches
            // on `Error::HttpError` / `Error::HttpNotOk`, so wrapping this in a
            // stringly `InternalError` would silently make every failure terminal.
            let response = request.send().await.map_err(redact_reqwest_url)?;
            if self.coordinator.is_none() || !response.status().is_redirection() {
                return Ok(response);
            }
            let Some(location) = response
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|l| l.to_str().ok())
            else {
                return Ok(response);
            };
            url = url.join(location).map_err(|e| {
                Error::Protocol(format!(
                    "segment {} redirected to an invalid location: {e}",
                    redact_uri(url.as_str())
                ))
            })?;
            tracing::debug!("Segment redirected to {}", redact_uri(url.as_str()));
        }
        Err(Error::Protocol(format!(
            "segment {} redirected more than {MAX_SEGMENT_REDIRECTS} times",
            redact_uri(uri)
        )))
    }

    /// Acknowledge a segment after successful download
    /// This is best-effort and non-fatal - failures are logged but don't prevent data retrieval
    async fn acknowledge_segment(
        &self,
        ack_uri: &str,
        headers: Option<&HashMap<String, Vec<String>>>,
    ) -> Result<()> {
        tracing::debug!("Acknowledging segment: {}", redact_uri(ack_uri));

        // GET, as Trino serves it (`CoordinatorSegmentResource`'s
        // `@GET /v1/spooled/ack/{identifier}`) and its Java client sends it.
        let url = url::Url::parse(ack_uri).map_err(|e| {
            Error::Protocol(format!("invalid ack URI {}: {e}", redact_uri(ack_uri)))
        })?;
        let mut request = self.client_for(&url).get(url);

        // Apply headers if provided
        if let Some(headers_map) = headers {
            for (key, values) in headers_map {
                for value in values {
                    request = request.header(key, value);
                }
            }
        }

        let response = request.send().await.map_err(|e| {
            Error::InternalError(format!(
                "Failed to send acknowledgment to {}: {}",
                redact_uri(ack_uri),
                redact_reqwest_url(e)
            ))
        })?;

        if !response.status().is_success() {
            tracing::warn!(
                "Acknowledgment returned non-success status: {} for {}",
                response.status(),
                redact_uri(ack_uri)
            );
        }

        Ok(())
    }
}

/// Decompress gzip-compressed data
fn decompress_gzip(compressed_data: &[u8]) -> Result<Vec<u8>> {
    let mut decoder = GzDecoder::new(compressed_data);
    let mut decompressed = Vec::new();

    decoder
        .read_to_end(&mut decompressed)
        .map_err(|e| Error::Decode(format!("Failed to decompress gzip data: {}", e)))?;

    Ok(decompressed)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A presigned segment URL is a bearer credential for that object. It must
    /// never reach a log line or an error message intact.
    #[test]
    fn redact_uri_removes_the_presigned_query() {
        let signed = "http://minio:9003/spooling/segments/01KYRV.json%2Bzstd\
                      ?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=minioadmin\
                      &X-Amz-Signature=dec77808af5572babba07ca1d41b0858554897018be9d16ed53ad792072c87bb";
        let redacted = redact_uri(signed);
        assert_eq!(
            redacted,
            "http://minio:9003/spooling/segments/01KYRV.json%2Bzstd?<redacted>"
        );
        assert!(!redacted.contains("X-Amz-Signature"));
        assert!(!redacted.contains("dec77808"));
    }

    #[test]
    fn redact_uri_leaves_an_unsigned_uri_alone() {
        let plain = "http://storage.example.com/segments/abc.json";
        assert_eq!(redact_uri(plain), plain);
    }

    /// A reqwest client builder with a crypto provider in place: under
    /// `rustls-ring` nothing else guarantees one is installed in this process.
    fn client_builder() -> reqwest::ClientBuilder {
        crate::tls::prepare_crypto_provider();
        Client::builder()
    }

    #[tokio::test]
    async fn a_failed_fetch_does_not_print_the_signature() {
        // 192.0.2.0/24 is TEST-NET-1, so this connect cannot succeed.
        let client = client_builder()
            .connect_timeout(std::time::Duration::from_millis(200))
            .build()
            .unwrap();
        let fetcher = SegmentFetcher::new(client);
        let uri = "http://192.0.2.1:9003/spooling/segments/x.json\
                   ?X-Amz-Signature=SUPERSECRETSIGNATURE&X-Amz-Credential=minioadmin";

        let err = fetcher
            .fetch_spooled_segment(uri, None)
            .await
            .expect_err("connecting to TEST-NET-1 must fail");
        let rendered = format!("{err}");
        assert!(
            !rendered.contains("SUPERSECRETSIGNATURE"),
            "the presigned signature leaked into the error: {rendered}"
        );
        // The error class must survive redaction — `need_retry_fetch` matches
        // on it, so turning this into a stringly error would make every
        // transient segment failure terminal.
        assert!(
            matches!(err, Error::HttpError(_)),
            "expected Error::HttpError, got {err:?}"
        );
    }

    /// Serve one HTTP response per connection: the bodies in `bodies` in turn,
    /// each announcing `Content-Length: 64`, so a short one is cut off when
    /// the connection closes.
    fn truncating_server(bodies: Vec<&'static str>) -> u16 {
        use std::io::{Read as _, Write as _};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            let mut bodies = bodies.into_iter();
            for mut tcp in listener.incoming().flatten() {
                let mut buf = [0u8; 4096];
                let _ = tcp.read(&mut buf);
                let body = bodies.next().unwrap_or("");
                let _ = write!(
                    tcp,
                    "HTTP/1.1 200 OK\r\nContent-Length: 64\r\nConnection: close\r\n\r\n{body}"
                );
                // Dropping `tcp` closes the connection mid-body when short.
            }
        });
        port
    }

    fn spooled(uri: String, ack_uri: Option<String>) -> Segment {
        serde_json::from_value(serde_json::json!({
            "type": "spooled", "uri": uri, "ackUri": ack_uri, "metadata": {}
        }))
        .unwrap()
    }

    fn fast_retry(n: usize) -> RetryPolicy {
        RetryPolicy {
            max_retries: n,
            min_delay: std::time::Duration::from_millis(1),
            max_delay: std::time::Duration::from_millis(2),
            jitter: false,
        }
    }

    /// A body cut short keeps its error class, is redacted, and is retried.
    #[tokio::test]
    async fn a_truncated_body_is_redacted_and_retried() {
        let full: &'static str = Box::leak(format!("[[1]]{}", " ".repeat(59)).into_boxed_str());
        let port = truncating_server(vec!["[[1", full]);
        let mut fetcher = SegmentFetcher::new(client_builder().build().unwrap());
        fetcher.set_retry_policy(fast_retry(2));
        let uri = format!("http://127.0.0.1:{port}/s/0?X-Amz-Signature=SUPERSECRETSIGNATURE");

        let got = fetcher.fetch_segment(&spooled(uri, None)).await.unwrap();
        assert_eq!(got.data.len(), 64, "the retry must deliver the whole body");
    }

    #[tokio::test]
    async fn a_truncated_body_does_not_print_the_signature() {
        let port = truncating_server(vec!["[[1"]);
        let fetcher = SegmentFetcher::new(client_builder().build().unwrap());
        let uri = format!("http://127.0.0.1:{port}/s/0?X-Amz-Signature=SUPERSECRETSIGNATURE");

        let err = fetcher.fetch_spooled_segment(&uri, None).await.unwrap_err();
        let rendered = format!("{err} {err:?}");
        assert!(
            !rendered.contains("SUPERSECRETSIGNATURE"),
            "the presigned signature leaked into the error: {rendered}"
        );
        assert!(
            need_retry_segment(&err),
            "a truncated body must stay retryable, got {err:?}"
        );
    }

    /// Trino serves the acknowledgement as `GET /v1/spooled/ack/{id}`; a POST
    /// gets a 405 and the segment is never released early.
    #[tokio::test]
    async fn the_acknowledgement_is_a_get() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/spooled/download/x"))
            .respond_with(ResponseTemplate::new(200).set_body_string("[[1]]"))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/spooled/ack/x"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;
        let fetcher = SegmentFetcher::new(client_builder().build().unwrap());
        let uri = server.uri();
        let segment = spooled(
            format!("{uri}/v1/spooled/download/x"),
            Some(format!("{uri}/v1/spooled/ack/x")),
        );

        fetcher.fetch_segment(&segment).await.unwrap();
        server.verify().await;
    }
}
