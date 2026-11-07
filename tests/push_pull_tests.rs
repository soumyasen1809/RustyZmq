mod common;

use crate::common::{
    diagnostics::init_logging,
    generator::{test_ipc_address, test_tcp_address},
};
use rusty_zmq::{
    operations::{
        push_pull::{ZmqPullSocket, ZmqPushSocket},
        zmq_operations::{Pull, Push},
    },
    zmq_bind::{zmq_bind, zmq_unbind},
    zmq_connect::zmq_connect,
    zmq_error::ZmqError,
};

#[tokio::test]
async fn push_pull_tcp_socket() -> Result<(), ZmqError> {
    init_logging();

    let tcp_addr = test_tcp_address();
    tracing::debug!("{tcp_addr:#?}");

    // Server
    let listener_type = zmq_bind::<Push>(&tcp_addr).await?;
    let mut push_sock = ZmqPushSocket::new();

    // Client - 1
    let zmq_sock_client1 = zmq_connect::<Pull>(&tcp_addr).await?;
    let mut pull_sock1 = ZmqPullSocket::new(zmq_sock_client1);

    // Network connection establishment is point-to-point.
    // Every time a client calls `zmq_connect::<Pull>`,
    // it initiates a distinct TCP/ Unix domain socket connection.
    // Under the hood, `listener_type.zmq_accept()` invokes the system's `accept()` call,
    // which blocks for and returns one specific incoming client stream.
    // A single `accept()` call only establishes one connection handle.
    // Hence, `listener_type.zmq_accept()` needs to be done after each `zmq_connect`
    let zmq_sock_server = listener_type.zmq_accept().await?;
    let client_id1 = push_sock.add_client(zmq_sock_server);

    // Client - 2
    let zmq_sock_client2 = zmq_connect::<Pull>(&tcp_addr).await?;
    let mut pull_sock2 = ZmqPullSocket::new(zmq_sock_client2);

    let zmq_sock_server = listener_type.zmq_accept().await?;
    let client_id2 = push_sock.add_client(zmq_sock_server);

    // Client - 3
    let zmq_sock_client3 = zmq_connect::<Pull>(&tcp_addr).await?;
    let mut pull_sock3 = ZmqPullSocket::new(zmq_sock_client3);

    let zmq_sock_server = listener_type.zmq_accept().await?;
    let _ = push_sock.add_client(zmq_sock_server);

    // Server send message
    let send_msg_buf = "Hello1";
    push_sock.zmq_send(send_msg_buf.as_bytes()).await?;
    let send_msg_buf = "Hello2";
    push_sock.zmq_send(send_msg_buf.as_bytes()).await?;
    let send_msg_buf = "Hello3";
    push_sock.zmq_send(send_msg_buf.as_bytes()).await?;

    // Client - 1 receive message
    let mut recv_msg_buf = [0_u8; 1024];
    let bytes_written = pull_sock1.zmq_receive(&mut recv_msg_buf).await?;
    let msg_buf = String::from_utf8(recv_msg_buf[..bytes_written].to_vec())
        .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    assert_eq!(msg_buf, "Hello1");

    push_sock.remove_client(client_id1)?;

    // Client - 2 receive message
    let mut recv_msg_buf = [0_u8; 1024];
    let bytes_written = pull_sock2.zmq_receive(&mut recv_msg_buf).await?;
    let msg_buf = String::from_utf8(recv_msg_buf[..bytes_written].to_vec())
        .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    assert_eq!(msg_buf, "Hello2");

    // Client - 3 receive message
    let mut recv_msg_buf = [0_u8; 1024];
    let bytes_written = pull_sock3.zmq_receive(&mut recv_msg_buf).await?;
    let msg_buf = String::from_utf8(recv_msg_buf[..bytes_written].to_vec())
        .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    assert_eq!(msg_buf, "Hello3");

    push_sock.remove_client(client_id2)?;

    // Server send message
    let send_msg_buf = "Hello4";
    push_sock.zmq_send(send_msg_buf.as_bytes()).await?;

    // Client - 3 receive message again since Client - 1 and -2 are removed
    let mut recv_msg_buf = [0_u8; 1024];
    let bytes_written = pull_sock3.zmq_receive(&mut recv_msg_buf).await?;
    let msg_buf = String::from_utf8(recv_msg_buf[..bytes_written].to_vec())
        .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    assert_eq!(msg_buf, "Hello4");

    zmq_unbind::<Push>(&tcp_addr).await?;

    Ok(())
}

#[tokio::test]
async fn push_pull_ipc_socket() -> Result<(), ZmqError> {
    init_logging();

    let (_dir, ipc_addr) = test_ipc_address()?;
    tracing::debug!("{ipc_addr:#?}");

    // Server
    let listener_type = zmq_bind::<Push>(&ipc_addr).await?;
    let mut push_sock = ZmqPushSocket::new();

    // Client - 1
    let zmq_sock_client1 = zmq_connect(&ipc_addr).await?;
    let mut pull_sock1 = ZmqPullSocket::new(zmq_sock_client1);

    let zmq_sock_server = listener_type.zmq_accept().await?;
    let client_id1 = push_sock.add_client(zmq_sock_server);

    // Client - 2
    let zmq_sock_client2 = zmq_connect::<Pull>(&ipc_addr).await?;
    let mut pull_sock2 = ZmqPullSocket::new(zmq_sock_client2);

    let zmq_sock_server = listener_type.zmq_accept().await?;
    let client_id2 = push_sock.add_client(zmq_sock_server);

    // Client - 3
    let zmq_sock_client3 = zmq_connect::<Pull>(&ipc_addr).await?;
    let mut pull_sock3 = ZmqPullSocket::new(zmq_sock_client3);

    let zmq_sock_server = listener_type.zmq_accept().await?;
    let _ = push_sock.add_client(zmq_sock_server);

    // Server send message
    let send_msg_buf = "Hello1";
    push_sock.zmq_send(send_msg_buf.as_bytes()).await?;
    let send_msg_buf = "Hello2";
    push_sock.zmq_send(send_msg_buf.as_bytes()).await?;
    let send_msg_buf = "Hello3";
    push_sock.zmq_send(send_msg_buf.as_bytes()).await?;

    // Client - 1 receive message
    let mut recv_msg_buf = [0_u8; 1024];
    let bytes_written = pull_sock1.zmq_receive(&mut recv_msg_buf).await?;
    let msg_buf = String::from_utf8(recv_msg_buf[..bytes_written].to_vec())
        .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    assert_eq!(msg_buf, "Hello1");

    push_sock.remove_client(client_id1)?;

    // Client - 2 receive message
    let mut recv_msg_buf = [0_u8; 1024];
    let bytes_written = pull_sock2.zmq_receive(&mut recv_msg_buf).await?;
    let msg_buf = String::from_utf8(recv_msg_buf[..bytes_written].to_vec())
        .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    assert_eq!(msg_buf, "Hello2");

    // Client - 3 receive message
    let mut recv_msg_buf = [0_u8; 1024];
    let bytes_written = pull_sock3.zmq_receive(&mut recv_msg_buf).await?;
    let msg_buf = String::from_utf8(recv_msg_buf[..bytes_written].to_vec())
        .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    assert_eq!(msg_buf, "Hello3");

    push_sock.remove_client(client_id2)?;

    // Server send message
    let send_msg_buf = "Hello4";
    push_sock.zmq_send(send_msg_buf.as_bytes()).await?;

    // Client - 3 receive message again since Client - 1 and -2 are removed
    let mut recv_msg_buf = [0_u8; 1024];
    let bytes_written = pull_sock3.zmq_receive(&mut recv_msg_buf).await?;
    let msg_buf = String::from_utf8(recv_msg_buf[..bytes_written].to_vec())
        .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    assert_eq!(msg_buf, "Hello4");

    zmq_unbind::<Push>(&ipc_addr).await?;

    Ok(())
}
