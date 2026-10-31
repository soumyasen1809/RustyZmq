mod common;

use crate::common::diagnostics::init_logging;
use rusty_zmq::{zmq_bind::zmq_bind, zmq_connect::zmq_connect, zmq_error::ZmqError};

const TCP_ADDR: &str = "tcp://127.0.0.1:8081";
const IPC_ADDR: &str = "ipc:///tmp/unix_zmq_connect_test.sock";

#[test]
fn connect_tcp_address() -> Result<(), ZmqError> {
    init_logging();

    // Server
    let listener_type = zmq_bind(&TCP_ADDR)?;

    // Client
    let zmq_sock_client = zmq_connect(&TCP_ADDR)?;
    log::debug!("[ZMQ SOCKET] : {zmq_sock_client:#?}");
    assert!(TCP_ADDR.contains(&zmq_sock_client.socket_addr().address()?));

    let zmq_sock_server = listener_type.zmq_accept()?;
    log::debug!("[ZMQ SOCKET] : {zmq_sock_server:#?}");

    Ok(())
}

#[test]
fn connect_ipc_address() -> Result<(), ZmqError> {
    init_logging();

    // Server
    let listener_type = zmq_bind(&IPC_ADDR)?;

    // Client
    let zmq_sock_client = zmq_connect(&IPC_ADDR)?;
    log::debug!("[ZMQ SOCKET] : {zmq_sock_client:#?}");
    assert!(IPC_ADDR.contains(&zmq_sock_client.socket_addr().address()?));

    let zmq_sock_server = listener_type.zmq_accept()?;
    log::debug!("[ZMQ SOCKET] : {zmq_sock_server:#?}");

    Ok(())
}
