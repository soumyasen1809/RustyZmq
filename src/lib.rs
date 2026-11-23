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
    use std::sync::Arc;

    use crate::{socket_types::listener::ListenerType, zmq_bind::zmq_bind, zmq_error::ZmqError};
    use tempfile::TempDir;

    const TCP_ADDR: &str = "tcp://127.0.0.1:0"; // Use port = 0 so that the OS chooses a free port
    const TEST_SOCK: &str = "_test.sock";

    pub(crate) fn get_temp_path() -> Result<(TempDir, String), ZmqError> {
        let temp_dir = TempDir::new().map_err(|e| ZmqError::TempDirError(e.to_string()))?;
        let temp_path = temp_dir.path().join(TEST_SOCK);
        let temp_path_str = temp_path.to_str().ok_or(ZmqError::ConversionError(
            "Unable to convert temp path".to_string(),
        ))?;
        Ok((temp_dir, format!("ipc://{}", temp_path_str)))
    }

    pub(crate) async fn get_tcp_listener_with_local_address<Operation: Send + Sync>()
    -> Result<(Arc<ListenerType>, String), ZmqError> {
        let listener = zmq_bind(&TCP_ADDR).await?;
        tracing::debug!("Listener: {listener:#?}");
        let local_addr = listener.local_addr()?; // Port 0 has been chosen - so use local_addr to get the actual port selected by the OS

        let client_addr = format!("tcp://{}", local_addr);
        Ok((listener, client_addr))
    }
}
