//! HTTP proxy configuration for coordinator and segment traffic.
use std::fmt;

use reqwest::Url;

use crate::error::{Error, Result};

/// An HTTP or HTTPS proxy, applied to every request the client makes.
///
/// Set it with [`ClientBuilder::proxy`](crate::client::ClientBuilder::proxy).
///
/// Its `Debug` output redacts the Basic-auth password and any password in the
/// URL, so a logged configuration does not leak the proxy credential.
#[derive(Clone)]
pub struct Proxy {
    pub(crate) url: Url,
    pub(crate) basic_auth: Option<(String, String)>,
}

impl Proxy {
    /// Route all requests through `url`.
    ///
    /// Only `http` and `https` are supported. SOCKS would need `reqwest`'s
    /// `socks` feature, which this crate does not enable, so a `socks5://` URL
    /// is rejected here rather than failing later at connect time.
    pub fn all(url: impl AsRef<str>) -> Result<Self> {
        let parsed = Url::parse(url.as_ref())
            .map_err(|e| Error::InvalidProxy(format!("{}: {e}", redact_userinfo(url.as_ref()))))?;
        match parsed.scheme() {
            "http" | "https" => {}
            other => {
                return Err(Error::InvalidProxy(format!(
                    "unsupported proxy scheme `{other}`; only http and https are supported"
                )))
            }
        }
        Ok(Self {
            url: parsed,
            basic_auth: None,
        })
    }

    /// Authenticate to the proxy with HTTP Basic credentials.
    pub fn basic_auth(mut self, username: impl ToString, password: impl ToString) -> Self {
        self.basic_auth = Some((username.to_string(), password.to_string()));
        self
    }

    pub(crate) fn to_reqwest(&self) -> Result<reqwest::Proxy> {
        let mut proxy = reqwest::Proxy::all(self.url.as_str())?;
        if let Some((user, password)) = &self.basic_auth {
            proxy = proxy.basic_auth(user, password);
        }
        Ok(proxy)
    }
}

impl fmt::Debug for Proxy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut url = self.url.clone();
        if url.password().is_some() {
            let _ = url.set_password(Some("redacted"));
        }
        f.debug_struct("Proxy")
            .field("url", &url.as_str())
            .field(
                "basic_auth",
                &self
                    .basic_auth
                    .as_ref()
                    .map(|(user, _)| (user.as_str(), "<redacted>")),
            )
            .finish()
    }
}

/// Hide the userinfo (`user:password@`) of a proxy URL that failed to parse,
/// before it is echoed into an error: the parser cannot be relied on to have
/// found it, so cut everything between the scheme separator and the last `@`
/// of the authority.
fn redact_userinfo(raw: &str) -> String {
    let start = raw.find("://").map_or(0, |i| i + 3);
    let authority_end = raw[start..]
        .find(['/', '?', '#'])
        .map_or(raw.len(), |i| start + i);
    match raw[start..authority_end].rfind('@') {
        Some(at) => format!("{}<redacted>@{}", &raw[..start], &raw[start + at + 1..]),
        None => raw.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Error;

    #[test]
    fn http_and_https_are_accepted() {
        assert!(Proxy::all("http://proxy.example.com:3128").is_ok());
        assert!(Proxy::all("https://proxy.example.com:3128").is_ok());
    }

    #[test]
    fn socks_is_rejected_up_front() {
        // reqwest's `socks` feature is not enabled, so a SOCKS URL would be
        // accepted here and then fail obscurely at connect time.
        let err = Proxy::all("socks5://proxy.example.com:1080").unwrap_err();
        assert!(
            matches!(&err, Error::InvalidProxy(m) if m.contains("socks5")),
            "expected InvalidProxy naming the scheme, got {err:?}"
        );
    }

    #[test]
    fn a_malformed_url_is_rejected() {
        let err = Proxy::all("not a url").unwrap_err();
        assert!(
            matches!(err, Error::InvalidProxy(_)),
            "expected InvalidProxy, got {err:?}"
        );
    }

    #[test]
    fn basic_auth_is_retained() {
        let p = Proxy::all("http://proxy.example.com:3128")
            .unwrap()
            .basic_auth("u", "p");
        assert!(p.to_reqwest().is_ok());
    }

    #[test]
    fn debug_redacts_credentials() {
        let p = Proxy::all("http://url-user:url-secret@proxy.example.com:3128")
            .unwrap()
            .basic_auth("basic-user", "basic-secret");
        let dbg = format!("{p:?}");
        assert!(!dbg.contains("url-secret"), "{dbg}");
        assert!(!dbg.contains("basic-secret"), "{dbg}");
        assert!(dbg.contains("basic-user") && dbg.contains("proxy.example.com"));
    }

    #[test]
    fn a_malformed_url_does_not_echo_its_credentials() {
        let err = Proxy::all("http://user:s3cret@proxy example.com:3128").unwrap_err();
        let msg = err.to_string();
        assert!(matches!(err, Error::InvalidProxy(_)));
        assert!(!msg.contains("s3cret"), "{msg}");
        assert!(msg.contains("<redacted>@"), "{msg}");
    }

    #[test]
    fn redact_userinfo_leaves_urls_without_one_alone() {
        assert_eq!(redact_userinfo("http://p:1/x@y"), "http://p:1/x@y");
        assert_eq!(redact_userinfo("u:p@host"), "<redacted>@host");
    }
}
