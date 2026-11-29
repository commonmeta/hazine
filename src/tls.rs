//! The process-wide TLS provider. rustls is built with ring only (no aws-lc,
//! which needs cmake and C): commonmeta's HTTP client and the S3 client both
//! use it, and need it installed before their first connection.

/// Install ring as the default provider, once; later calls do nothing.
pub(crate) fn init() {
    // An error only means a provider is installed already, which is fine.
    let _ = rustls::crypto::ring::default_provider().install_default();
}
