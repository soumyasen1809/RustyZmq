mod common;

use crate::common::{
    diagnostics::init_logging,
    sock_types::{TestCommTypes, TestIpc, TestTcp},
};
use rusty_zmq::{
    operations::{
        req_resp::{ZmqRequestSocket, ZmqResponseSocket},
        zmq_operations::{Req, Resp},
    },
    zmq_accept::zmq_accept,
    zmq_bind::{zmq_bind, zmq_unbind},
    zmq_connect::zmq_connect,
    zmq_error::ZmqError,
};
use std::sync::Arc;

async fn send_receive_comm<T: TestCommTypes>() -> Result<(), ZmqError> {
    init_logging();

    let (_tmp_dir, addr) = T::test_address()?;
    tracing::debug!("{addr:#?}");

    // Server
    let listener_type = zmq_bind(&addr).await?;

    // Client
    let zmq_sock_client = zmq_connect::<Resp>(&addr, None).await?;
    tracing::debug!("[ZMQ SOCKET]: {zmq_sock_client:#?}");
    assert!(addr.contains(&zmq_sock_client.socket_addr().address()?));
    let mut point_client_sock = ZmqResponseSocket::new(zmq_sock_client);

    let zmq_sock_server = zmq_accept::<Req>(Arc::clone(&listener_type), None).await?;
    tracing::debug!("[ZMQ SOCKET]: {zmq_sock_server:#?}");
    let mut point_server_sock = ZmqRequestSocket::new(zmq_sock_server);

    // Server send message
    let send_msg_buf = "Hola";
    point_server_sock
        .zmq_request(send_msg_buf.as_bytes())
        .await?;

    // Client receive message
    let mut recv_msg_buf = [0_u8; 1024];
    let bytes_written = point_client_sock.zmq_receive(&mut recv_msg_buf).await?;
    let msg_buf = String::from_utf8(recv_msg_buf[..bytes_written].to_vec())
        .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    assert_eq!(msg_buf, "Hola");

    // Client send response back
    let send_msg_buf = "Heyo";
    point_client_sock
        .zmq_response(send_msg_buf.as_bytes())
        .await?;

    // Server receive message
    let mut recv_msg_buf = [0_u8; 1024];
    let bytes_written = point_server_sock.zmq_receive(&mut recv_msg_buf).await?;
    let msg_buf = String::from_utf8(recv_msg_buf[..bytes_written].to_vec())
        .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    assert_eq!(msg_buf, "Heyo");

    // Server send message
    let send_msg_buf = "Ping1";
    point_server_sock
        .zmq_request(send_msg_buf.as_bytes())
        .await?;

    // Client receive message
    let mut recv_msg_buf = [0_u8; 1024];
    let bytes_written = point_client_sock.zmq_receive(&mut recv_msg_buf).await?;
    let msg_buf = String::from_utf8(recv_msg_buf[..bytes_written].to_vec())
        .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    assert_eq!(msg_buf, "Ping1");

    // Server tries send message again
    let send_msg_buf = "Ping2";
    let result = point_server_sock.zmq_request(send_msg_buf.as_bytes()).await;
    assert!(result.is_err()); // Server should send back error

    // Client send response back
    let send_msg_buf = "Pong1";
    point_client_sock
        .zmq_response(send_msg_buf.as_bytes())
        .await?;

    // Client send response back
    let send_msg_buf = "Pong2";
    let result = point_client_sock
        .zmq_response(send_msg_buf.as_bytes())
        .await;
    assert!(result.is_err()); // Client should send back error

    zmq_unbind(
        Arc::into_inner(listener_type)
            .ok_or(ZmqError::BindError("Listener type not present".to_string()))?,
    )
    .await?;

    Ok(())
}

#[tokio::test]
async fn test_send_receive_tcp() -> Result<(), ZmqError> {
    send_receive_comm::<TestTcp>().await
}

#[tokio::test]
async fn test_send_receive_ipc() -> Result<(), ZmqError> {
    send_receive_comm::<TestIpc>().await
}
