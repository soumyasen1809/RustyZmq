mod common;

#[cfg(feature = "tls")]
use crate::common::test_tls::{FAKE_TLS_DOMAIN, INVALID_CERT_DANGER_ACCEPT, get_fake_identity};
use crate::common::{
    diagnostics::init_logging,
    sock_types::{TestCommTypes, TestIpc, TestTcp},
};
use rusty_zmq::{
    operations::{
        push_pull::{ZmqPullSocket, ZmqPushSocket},
        zmq_operations::{Pull, Push},
    },
    socket_types::reconnection::ReconnectionPolicy,
    zmq_accept::zmq_accept,
    zmq_bind::{zmq_bind, zmq_unbind},
    zmq_connect::zmq_connect,
    zmq_error::ZmqError,
};
use std::sync::Arc;

async fn push_pull_comm_socket<T: TestCommTypes>() -> Result<(), ZmqError> {
    init_logging();

    let (_tmp_dir, addr) = T::test_address()?;
    tracing::debug!("{addr:#?}");

    // Server
    let listener_type = zmq_bind(&addr).await?;
    let mut push_sock = ZmqPushSocket::new();

    // Client - 1
    let zmq_sock_client1_fut = zmq_connect::<Pull>(
        &addr,
        None,
        ReconnectionPolicy::None,
        #[cfg(feature = "tls")]
        FAKE_TLS_DOMAIN,
        #[cfg(feature = "tls")]
        INVALID_CERT_DANGER_ACCEPT,
    );

    // Network connection establishment is point-to-point.
    // Every time a client calls `zmq_connect::<Pull>`,
    // it initiates a distinct TCP/ Unix domain socket connection.
    // Under the hood, `listener_type.zmq_accept()` invokes the system's `accept()` call,
    // which blocks for and returns one specific incoming client stream.
    // A single `accept()` call only establishes one connection handle.
    // Hence, `listener_type.zmq_accept()` needs to be done after each `zmq_connect`
    let zmq_sock_server_fut = zmq_accept::<Push>(
        Arc::clone(&listener_type),
        None,
        ReconnectionPolicy::None,
        #[cfg(feature = "tls")]
        get_fake_identity()?,
    );

    let (zmq_sock_client1, zmq_sock_server) =
        tokio::try_join!(zmq_sock_client1_fut, zmq_sock_server_fut)?;

    let mut pull_sock1 = ZmqPullSocket::new(zmq_sock_client1);

    let client_id1 = push_sock.add_client(zmq_sock_server)?;

    // Client - 2
    let zmq_sock_client2_fut = zmq_connect::<Pull>(
        &addr,
        None,
        ReconnectionPolicy::None,
        #[cfg(feature = "tls")]
        FAKE_TLS_DOMAIN,
        #[cfg(feature = "tls")]
        INVALID_CERT_DANGER_ACCEPT,
    );

    let zmq_sock_server_fut = zmq_accept(
        Arc::clone(&listener_type),
        None,
        ReconnectionPolicy::None,
        #[cfg(feature = "tls")]
        get_fake_identity()?,
    );

    let (zmq_sock_client2, zmq_sock_server) =
        tokio::try_join!(zmq_sock_client2_fut, zmq_sock_server_fut)?;

    let mut pull_sock2 = ZmqPullSocket::new(zmq_sock_client2);

    let client_id2 = push_sock.add_client(zmq_sock_server)?;

    // Client - 3
    let zmq_sock_client3_fut = zmq_connect::<Pull>(
        &addr,
        None,
        ReconnectionPolicy::None,
        #[cfg(feature = "tls")]
        FAKE_TLS_DOMAIN,
        #[cfg(feature = "tls")]
        INVALID_CERT_DANGER_ACCEPT,
    );

    let zmq_sock_server_fut = zmq_accept(
        Arc::clone(&listener_type),
        None,
        ReconnectionPolicy::None,
        #[cfg(feature = "tls")]
        get_fake_identity()?,
    );

    let (zmq_sock_client3, zmq_sock_server) =
        tokio::try_join!(zmq_sock_client3_fut, zmq_sock_server_fut)?;

    let mut pull_sock3 = ZmqPullSocket::new(zmq_sock_client3);

    let _ = push_sock.add_client(zmq_sock_server);

    // Server send message
    let send_msg_buf = "Hello1";
    push_sock.zmq_send(send_msg_buf.as_bytes())?;
    let send_msg_buf = "Hello2";
    push_sock.zmq_send(send_msg_buf.as_bytes())?;
    let send_msg_buf = "Hello3";
    push_sock.zmq_send(send_msg_buf.as_bytes())?;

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
    push_sock.zmq_send(send_msg_buf.as_bytes())?;

    // Client - 3 receive message again since Client - 1 and -2 are removed
    let mut recv_msg_buf = [0_u8; 1024];
    let bytes_written = pull_sock3.zmq_receive(&mut recv_msg_buf).await?;
    let msg_buf = String::from_utf8(recv_msg_buf[..bytes_written].to_vec())
        .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    assert_eq!(msg_buf, "Hello4");

    zmq_unbind(listener_type).await?;

    Ok(())
}

#[tokio::test]
async fn test_push_pull_tcp_socket() -> Result<(), ZmqError> {
    push_pull_comm_socket::<TestTcp>().await
}

#[tokio::test]
async fn test_push_pull_ipc_socket() -> Result<(), ZmqError> {
    push_pull_comm_socket::<TestIpc>().await
}
