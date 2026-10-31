use rusty_zmq::zmq_error::ZmqError;
use std::sync::atomic::{AtomicUsize, Ordering};
use tempfile::TempDir;

const TEST_SOCK: &str = "_test.sock";

static UNIQUE_NUM: AtomicUsize = AtomicUsize::new(0);

/// TCP Address format - "tcp://127.0.0.1:8081"
pub(crate) fn test_tcp_address() -> String {
    "tcp://127.0.0.1:".to_string() + &unique_port().to_string()
}

/// IPC Address format - "ipc:///tmp/unix_zmq_8081_test.sock"
pub(crate) fn test_ipc_address() -> Result<(TempDir, String), ZmqError> {
    let temp_dir = TempDir::new().map_err(|e| ZmqError::TempDirError(e.to_string()))?;
    let temp_path = temp_dir.path().join(TEST_SOCK);
    let temp_path_str = temp_path.to_str().ok_or(ZmqError::ConversionError(
        "Unable to convert temp path".to_string(),
    ))?;
    Ok((temp_dir, format!("ipc://{}", temp_path_str)))
}

fn generator() -> usize {
    UNIQUE_NUM.fetch_add(1, Ordering::Relaxed)
}

fn unique_port() -> usize {
    8080 + generator()
}
