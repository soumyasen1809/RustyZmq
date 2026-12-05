pub mod operations;
pub mod socket_types;
pub mod zmq_accept;
pub mod zmq_bind;
pub mod zmq_connect;
pub mod zmq_error;

pub(crate) mod communication_types;
pub(crate) mod diagnostics;
pub(crate) mod parse;
pub(crate) mod zmq_socket;

pub mod metrics_diagnostics {
    use crate::{diagnostics::metrics::get_metrics, zmq_error::ZmqError};

    pub fn write_metrics_to_prometheus() -> Result<String, ZmqError> {
        get_metrics().write_metrics_to_prometheus()
    }
}

#[cfg(test)]
pub(crate) mod test_utils {
    use crate::{socket_types::listener::ListenerType, zmq_bind::zmq_bind, zmq_error::ZmqError};
    #[cfg(feature = "tls")]
    use rcgen::{Certificate, CertificateParams, KeyPair, PKCS_RSA_SHA256};
    use std::sync::Arc;
    #[cfg(feature = "fake_comm")]
    use std::sync::atomic::{AtomicU32, Ordering};
    use tempfile::TempDir;
    #[cfg(feature = "tls")]
    use time::{Duration, OffsetDateTime};
    #[cfg(feature = "tls")]
    use tokio_native_tls::native_tls;

    const TCP_ADDR: &str = "tcp://127.0.0.1:0"; // Use port = 0 so that the OS chooses a free port
    const TEST_SOCK: &str = "_test.sock";
    #[cfg(feature = "fake_comm")]
    const FAKE_ADDR: &str = "fake://fake_addr";
    #[cfg(feature = "fake_comm")]
    static UNIQUE_ID: AtomicU32 = AtomicU32::new(0);
    #[cfg(feature = "fake_comm")]
    fn generate_fake_addr() -> String {
        let unique_id = UNIQUE_ID.fetch_add(1, Ordering::Relaxed);
        format!("{}_{}", FAKE_ADDR, unique_id)
    }

    pub(crate) fn get_temp_path() -> Result<(TempDir, String), ZmqError> {
        let temp_dir = TempDir::new().map_err(|e| ZmqError::TempDirError(e.to_string()))?;
        let temp_path = temp_dir.path().join(TEST_SOCK);
        let temp_path_str = temp_path.to_str().ok_or(ZmqError::ConversionError(
            "Unable to convert temp path".to_string(),
        ))?;
        Ok((temp_dir, format!("ipc://{}", temp_path_str)))
    }

    pub(crate) async fn get_tcp_listener_with_local_address()
    -> Result<(Arc<ListenerType>, String), ZmqError> {
        let listener = zmq_bind(&TCP_ADDR).await?;
        tracing::debug!("Listener: {listener:#?}");
        let local_addr = listener.local_addr().await?; // Port 0 has been chosen - so use local_addr to get the actual port selected by the OS

        let client_addr = format!("tcp://{}", local_addr);
        Ok((listener, client_addr))
    }

    #[cfg(feature = "fake_comm")]
    pub(crate) async fn get_fake_listener_with_address()
    -> Result<(Arc<ListenerType>, String), ZmqError> {
        let fake_addr = generate_fake_addr();
        let listener = zmq_bind(&fake_addr).await?;
        let client_addr = fake_addr;

        Ok((listener, client_addr))
    }

    #[cfg(feature = "tls")]
    pub(crate) const FAKE_TLS_DOMAIN: &str = "localhost";

    #[cfg(feature = "tls")]
    pub(crate) fn get_fake_identity() -> Result<native_tls::Identity, ZmqError> {
        let (cert, signing_key) = get_test_certificate()?;
        native_tls::Identity::from_pkcs8(
            cert.pem().as_bytes(),
            signing_key.serialize_pem().as_bytes(),
        )
        .map_err(|e| ZmqError::TlsError(e.to_string()))
    }

    #[cfg(feature = "tls")]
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

        let signing_key = KeyPair::generate_for(&PKCS_RSA_SHA256)
            .map_err(|e| ZmqError::TlsError(e.to_string()))?;
        let cert = params
            .self_signed(&signing_key)
            .map_err(|e| ZmqError::TlsError(e.to_string()))?;
        Ok((cert, signing_key))
    }
}
