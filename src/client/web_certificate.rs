/// Browser WebTransport certificate policies. Browsers do not permit skipping TLS verification.
#[derive(Debug, Clone, Default)]
pub enum CertificateVerificationMode {
    /// Use the browser's normal HTTPS trust store.
    #[default]
    SignedByCertificateAuthority,
    /// SHA-256 digests of trusted short-lived DER certificates, provisioned out of band.
    ServerCertificateHashes(Vec<[u8; 32]>),
}
