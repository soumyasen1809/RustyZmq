use std::sync::atomic::{AtomicUsize, Ordering};

static UNIQUE_NUM: AtomicUsize = AtomicUsize::new(0);

/// TCP Address format - "tcp://127.0.0.1:8081"
pub(crate) fn test_tcp_address() -> String {
    "tcp://127.0.0.1:".to_string() + &unique_port().to_string()
}

/// IPC Address format - "ipc:///tmp/unix_zmq_8081_test.sock"
pub(crate) fn test_ipc_address() -> String {
    "ipc:///tmp/unix_zmq_".to_string() + &unique_port().to_string() + "_test.sock"
}

fn generator() -> usize {
    UNIQUE_NUM.fetch_add(1, Ordering::Relaxed)
}

fn unique_port() -> usize {
    8080 + generator()
}
