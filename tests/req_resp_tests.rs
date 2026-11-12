mod common;

use crate::common::{
    diagnostics::init_logging,
    generator::{test_ipc_address, test_tcp_address},
};
use rusty_zmq::{
    operations::{
        req_resp::{ZmqRequestSocket, ZmqResponseSocket},
        zmq_operations::{Req, Resp},
    },
    zmq_bind::{zmq_bind, zmq_unbind},
    zmq_connect::zmq_connect,
    zmq_error::ZmqError,
};

#[tokio::test]
async fn send_receive_tcp() -> Result<(), ZmqError> {
    init_logging();

    let tcp_addr = test_tcp_address();
    tracing::debug!("{tcp_addr:#?}");

    // Server
    let listener_type = zmq_bind::<Req>(&tcp_addr).await?;

    // Client
    let zmq_sock_client = zmq_connect::<Resp>(&tcp_addr).await?;
    tracing::debug!("[ZMQ SOCKET]: {zmq_sock_client:#?}");
    assert!(tcp_addr.contains(&zmq_sock_client.socket_addr().address()?));
    let mut point_client_sock = ZmqResponseSocket::new(zmq_sock_client);

    let zmq_sock_server = listener_type.zmq_accept::<Req>().await?;
    tracing::debug!("[ZMQ SOCKET]: {zmq_sock_server:#?}");
    let mut point_server_sock = ZmqRequestSocket::new(zmq_sock_server);

    // Server send message
    let send_msg_buf = "Ping";
    point_server_sock
        .zmq_request(send_msg_buf.as_bytes())
        .await?;

    // Client receive message
    let mut recv_msg_buf = [0_u8; 1024];
    let bytes_written = point_client_sock.zmq_receive(&mut recv_msg_buf).await?;
    let msg_buf = String::from_utf8(recv_msg_buf[..bytes_written].to_vec())
        .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    assert_eq!(msg_buf, "Ping");

    // Client send response back
    let send_msg_buf = "Pong";
    point_client_sock
        .zmq_response(send_msg_buf.as_bytes())
        .await?;

    // Server receive message
    let mut recv_msg_buf = [0_u8; 1024];
    let bytes_written = point_server_sock.zmq_receive(&mut recv_msg_buf).await?;
    let msg_buf = String::from_utf8(recv_msg_buf[..bytes_written].to_vec())
        .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    assert_eq!(msg_buf, "Pong");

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

    zmq_unbind::<Req>(listener_type).await?;

    Ok(())
}

#[tokio::test]
async fn send_receive_ipc() -> Result<(), ZmqError> {
    init_logging();

    let (_dir, ipc_addr) = test_ipc_address()?;
    tracing::debug!("{ipc_addr:#?}");

    // Server
    let listener_type = zmq_bind::<Req>(&ipc_addr).await?;

    // Client
    let zmq_sock_client = zmq_connect::<Resp>(&ipc_addr).await?;
    tracing::debug!("[ZMQ SOCKET]: {zmq_sock_client:#?}");
    assert!(ipc_addr.contains(&zmq_sock_client.socket_addr().address()?));
    let mut point_client_sock = ZmqResponseSocket::new(zmq_sock_client);

    let zmq_sock_server = listener_type.zmq_accept::<Req>().await?;
    tracing::debug!("[ZMQ SOCKET]: {zmq_sock_server:#?}");
    let mut point_server_sock = ZmqRequestSocket::new(zmq_sock_server);

    // Server send message
    let send_msg_buf = "Ping";
    point_server_sock
        .zmq_request(send_msg_buf.as_bytes())
        .await?;

    // Client receive message
    let mut recv_msg_buf = [0_u8; 1024];
    let bytes_written = point_client_sock.zmq_receive(&mut recv_msg_buf).await?;
    let msg_buf = String::from_utf8(recv_msg_buf[..bytes_written].to_vec())
        .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    assert_eq!(msg_buf, "Ping");

    // Client send response back
    let send_msg_buf = "Pong";
    point_client_sock
        .zmq_response(send_msg_buf.as_bytes())
        .await?;

    // Server receive message
    let mut recv_msg_buf = [0_u8; 1024];
    let bytes_written = point_server_sock.zmq_receive(&mut recv_msg_buf).await?;
    let msg_buf = String::from_utf8(recv_msg_buf[..bytes_written].to_vec())
        .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    assert_eq!(msg_buf, "Pong");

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

    zmq_unbind::<Req>(listener_type).await?;

    Ok(())
}
