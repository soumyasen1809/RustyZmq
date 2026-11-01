mod common;

use crate::common::{
    diagnostics::init_logging,
    generator::{test_ipc_address, test_tcp_address},
};
use rusty_zmq::{
    operations::all_operations::{Pull, Push},
    zmq_bind::{zmq_bind, zmq_unbind},
    zmq_connect::zmq_connect,
    zmq_error::ZmqError,
};

#[test]
fn send_receive_tcp() -> Result<(), ZmqError> {
    init_logging();

    let tcp_addr = test_tcp_address();
    log::debug!("{tcp_addr:#?}");

    // Server
    let listener_type = zmq_bind::<Push>(&tcp_addr)?;

    // Client
    let mut zmq_sock_client = zmq_connect::<Pull>(&tcp_addr)?;
    log::debug!("[ZMQ SOCKET]: {zmq_sock_client:#?}");
    assert!(tcp_addr.contains(&zmq_sock_client.socket_addr().address()?));

    let mut zmq_sock_server = listener_type.zmq_accept()?;
    log::debug!("[ZMQ SOCKET]: {zmq_sock_server:#?}");

    // Server send message
    let send_msg_buf = "Hello";
    zmq_sock_server.zmq_send(send_msg_buf.as_bytes())?;

    // Client receive message
    let mut recv_msg_buf = [0_u8; 1024];
    let bytes_written = zmq_sock_client.zmq_receive(&mut recv_msg_buf)?;
    let msg_buf = String::from_utf8(recv_msg_buf[..bytes_written].to_vec())
        .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
    log::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    assert_eq!(msg_buf, "Hello");

    zmq_unbind::<Push>(&tcp_addr)?;

    Ok(())
}

#[test]
fn send_receive_ipc() -> Result<(), ZmqError> {
    init_logging();

    let (_dir, ipc_addr) = test_ipc_address()?;
    log::debug!("{ipc_addr:#?}");

    // Server
    let listener_type = zmq_bind::<Push>(&ipc_addr)?;

    // Client
    let mut zmq_sock_client = zmq_connect(&ipc_addr)?;
    log::debug!("[ZMQ SOCKET]: {zmq_sock_client:#?}");
    assert!(ipc_addr.contains(&zmq_sock_client.socket_addr().address()?));

    let mut zmq_sock_server = listener_type.zmq_accept()?;
    log::debug!("[ZMQ SOCKET]: {zmq_sock_server:#?}");

    // Server send message
    let send_msg_buf = "Hello";
    zmq_sock_server.zmq_send(send_msg_buf.as_bytes())?;

    // Client receive message
    let mut recv_msg_buf = [0_u8; 1024];
    let bytes_written = zmq_sock_client.zmq_receive(&mut recv_msg_buf)?;
    let msg_buf = String::from_utf8(recv_msg_buf[..bytes_written].to_vec())
        .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
    log::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    assert_eq!(msg_buf, "Hello");

    zmq_unbind::<Push>(&ipc_addr)?;

    Ok(())
}
