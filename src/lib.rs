pub mod operations;
pub mod socket_types;
pub mod zmq_accept;
pub mod zmq_bind;
pub mod zmq_connect;
pub mod zmq_error;

pub(crate) mod communication_types;
pub(crate) mod parse;
pub(crate) mod zmq_socket;

#[cfg(test)]
pub(crate) mod diagnostics {
    use std::{error::Error, sync::Once};
    use tracing::level_filters::LevelFilter;

    static INIT: Once = Once::new();

    pub(crate) fn init_logging() {
        INIT.call_once(|| {
            if let Err(e) = logging() {
                eprintln!("{e:#?}");
            }
        });
    }

    fn logging() -> Result<(), Box<dyn Error + Send + Sync>> {
        tracing_subscriber::FmtSubscriber::builder()
            .with_max_level(LevelFilter::INFO)
            .with_level(true)
            .with_test_writer()
            .with_file(true)
            .with_thread_ids(true)
            .with_line_number(true)
            .try_init()
    }
}

#[cfg(test)]
pub(crate) mod test_utils {
    use crate::{socket_types::listener::ListenerType, zmq_bind::zmq_bind, zmq_error::ZmqError};
    use std::sync::Arc;
    #[cfg(feature = "fake_comm")]
    use std::sync::atomic::{AtomicU32, Ordering};
    use tempfile::TempDir;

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
}
