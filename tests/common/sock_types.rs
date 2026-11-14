use crate::common::generator::{test_ipc_address, test_tcp_address};
use rusty_zmq::zmq_error::ZmqError;
use tempfile::TempDir;

pub(crate) trait TestCommTypes {
    fn test_address() -> Result<(Option<TempDir>, String), ZmqError>;
}

#[derive(Debug)]
pub(crate) struct TestTcp;
#[derive(Debug)]
pub(crate) struct TestIpc;

impl TestCommTypes for TestTcp {
    fn test_address() -> Result<(Option<TempDir>, String), ZmqError> {
        Ok((None, test_tcp_address()))
    }
}
impl TestCommTypes for TestIpc {
    fn test_address() -> Result<(Option<TempDir>, String), ZmqError> {
        let (tmp_dir, addr) = test_ipc_address()?;
        Ok((Some(tmp_dir), addr))
    }
}
