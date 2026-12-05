use rcgen::{Certificate, CertificateParams, KeyPair, PKCS_RSA_SHA256};
use rusty_zmq::zmq_error::ZmqError;
use time::{Duration, OffsetDateTime};
use tokio_native_tls::native_tls;

pub(crate) const INVALID_CERT_DANGER_ACCEPT: bool = true;
pub(crate) const FAKE_TLS_DOMAIN: &str = "localhost";

pub(crate) fn get_fake_identity() -> Result<native_tls::Identity, ZmqError> {
    let (cert, signing_key) = get_test_certificate()?;
    native_tls::Identity::from_pkcs8(
        cert.pem().as_bytes(),
        signing_key.serialize_pem().as_bytes(),
    )
    .map_err(|e| ZmqError::TlsError(e.to_string()))
}

fn get_test_certificate() -> Result<(Certificate, KeyPair), ZmqError> {
    let mut params = CertificateParams::new(vec![FAKE_TLS_DOMAIN.to_string()])
        .map_err(|e| ZmqError::TlsError(e.to_string()))?;

    let day = Duration::new(86400, 0);
    params.not_before = OffsetDateTime::now_utc()
        .checked_sub(day)
        .ok_or(ZmqError::TlsError("Can not sub time".to_string()))?;
    params.not_after = OffsetDateTime::now_utc()
        .checked_add(day)
        .ok_or(ZmqError::TlsError("Can not add time".to_string()))?;

    let signing_key =
        KeyPair::generate_for(&PKCS_RSA_SHA256).map_err(|e| ZmqError::TlsError(e.to_string()))?;
    let cert = params
        .self_signed(&signing_key)
        .map_err(|e| ZmqError::TlsError(e.to_string()))?;
    Ok((cert, signing_key))
}
