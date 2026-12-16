//! TLS backend plumbing.
//!
//! The TLS provider is selected with cargo features (see the crate-level
//! documentation). Everything here is a no-op unless `rustls-ring` is enabled:
//! that backend takes rustls without a built-in provider, so `ring` has to be
//! installed in the process before a `reqwest::Client` is built.

/// Install `ring` as the process-wide default rustls provider, unless one is
/// already installed.
#[cfg(feature = "rustls-ring")]
pub(crate) fn prepare_crypto_provider() {
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        // Racing installs are fine: exactly one wins and the loser gets an
        // `Err` back, by which point a provider is installed either way.
        // `default_provider` is deprecated since rustls 0.23.48 (no post-quantum
        // kx groups) but is the only ring provider constructor that exists across
        // the whole supported `rustls >= 0.23.22` range.
        #[allow(deprecated)]
        let provider = rustls::crypto::ring::default_provider();
        let _ = provider.install_default();
    }
}

/// Nothing to prepare: `rustls-aws-lc-rs` carries its own provider, and under a
/// bare `rustls-no-provider` build installing one is the caller's job.
#[cfg(not(feature = "rustls-ring"))]
pub(crate) fn prepare_crypto_provider() {}

#[cfg(all(test, feature = "rustls-aws-lc-rs"))]
mod tests {
    use rustls::NamedGroup;

    /// The default aws-lc-rs backend must offer the post-quantum hybrid key
    /// exchange first (`rustls/prefer-post-quantum`).
    #[test]
    fn aws_lc_rs_prefers_post_quantum_kx() {
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        assert_eq!(
            provider.kx_groups[0].name(),
            NamedGroup::X25519MLKEM768,
            "X25519MLKEM768 must be the first offered key exchange group"
        );
    }
}
