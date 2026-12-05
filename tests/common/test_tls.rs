use rusty_zmq::zmq_error::ZmqError;
use tokio_native_tls::native_tls;

pub(crate) const INVALID_CERT_DANGER_ACCEPT: bool = true;

pub(crate) const FAKE_TLS_DOMAIN: &str = "localhost";
const TEST_IDENTITY: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/certs/test-identity.p12"
));
const TEST_PASS: &str = "test-password";

pub(crate) fn get_fake_identity() -> Result<native_tls::Identity, ZmqError> {
    native_tls::Identity::from_pkcs12(TEST_IDENTITY, TEST_PASS)
        .map_err(|e| ZmqError::TlsError(e.to_string()))
}
