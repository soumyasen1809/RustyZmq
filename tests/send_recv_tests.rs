mod common;

use crate::common::{
    diagnostics::init_logging,
    generator::{test_ipc_address, test_tcp_address},
};
use rusty_zmq::{
    operations::{
        point_send_receive::{ZmqPointReceiverSocket, ZmqPointSenderSocket},
        zmq_operations::{PointReceive, PointSend},
    },
    zmq_bind::{zmq_bind, zmq_unbind},
    zmq_connect::zmq_connect,
    zmq_error::ZmqError,
};
use std::time::Duration;

const TIMEOUT_DURATION: Duration = Duration::from_millis(1);

#[tokio::test]
async fn send_receive_tcp() -> Result<(), ZmqError> {
    init_logging();

    let tcp_addr = test_tcp_address();
    tracing::debug!("{tcp_addr:#?}");

    // Server
    let listener_type = zmq_bind::<PointSend>(&tcp_addr).await?;

    // Client
    let zmq_sock_client = zmq_connect::<PointReceive>(&tcp_addr).await?;
    tracing::debug!("[ZMQ SOCKET]: {zmq_sock_client:#?}");
    assert!(tcp_addr.contains(&zmq_sock_client.socket_addr().address()?));
    let mut point_client_sock = ZmqPointReceiverSocket::new(zmq_sock_client);

    let zmq_sock_server = listener_type.zmq_accept::<PointSend>().await?;
    tracing::debug!("[ZMQ SOCKET]: {zmq_sock_server:#?}");
    let mut point_server_sock = ZmqPointSenderSocket::new(zmq_sock_server);

    // Server send message
    let send_msg_buf = "Hello";
    point_server_sock.zmq_send(send_msg_buf.as_bytes()).await?;

    // Client receive message
    let mut recv_msg_buf = [0_u8; 1024];
    let bytes_written = point_client_sock.zmq_receive(&mut recv_msg_buf).await?;
    let msg_buf = String::from_utf8(recv_msg_buf[..bytes_written].to_vec())
        .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    assert_eq!(msg_buf, "Hello");

    zmq_unbind(listener_type).await?;

    Ok(())
}

#[tokio::test]
async fn send_receive_timeout_tcp() -> Result<(), ZmqError> {
    init_logging();

    let tcp_addr = test_tcp_address();
    tracing::debug!("{tcp_addr:#?}");

    // Server
    let listener_type = zmq_bind::<PointSend>(&tcp_addr).await?;

    // Client
    let mut zmq_sock_client = zmq_connect::<PointReceive>(&tcp_addr).await?;
    zmq_sock_client.set_receive_timeout(TIMEOUT_DURATION);
    tracing::debug!("[ZMQ SOCKET]: {zmq_sock_client:#?}");
    assert!(tcp_addr.contains(&zmq_sock_client.socket_addr().address()?));
    let mut point_client_sock = ZmqPointReceiverSocket::new(zmq_sock_client);

    // Server
    // Do not send any message from server and receiver should timeout

    // Client receive message
    let mut recv_msg_buf = [0_u8; 1024];
    let recv_result = point_client_sock.zmq_receive(&mut recv_msg_buf).await;
    assert!(recv_result.is_err());
    assert_eq!(
        recv_result.err().ok_or(ZmqError::ReceiveError(
            "Expected received message to be an Error".to_string()
        ))?,
        ZmqError::Timeout(TIMEOUT_DURATION)
    );

    zmq_unbind(listener_type).await?;

    Ok(())
}

#[tokio::test]
async fn send_receive_ipc() -> Result<(), ZmqError> {
    init_logging();

    let (_dir, ipc_addr) = test_ipc_address()?;
    tracing::debug!("{ipc_addr:#?}");

    // Server
    let listener_type = zmq_bind::<PointSend>(&ipc_addr).await?;

    // Client
    let zmq_sock_client = zmq_connect::<PointReceive>(&ipc_addr).await?;
    tracing::debug!("[ZMQ SOCKET]: {zmq_sock_client:#?}");
    assert!(ipc_addr.contains(&zmq_sock_client.socket_addr().address()?));
    let mut point_client_sock = ZmqPointReceiverSocket::new(zmq_sock_client);

    let zmq_sock_server = listener_type.zmq_accept::<PointSend>().await?;
    tracing::debug!("[ZMQ SOCKET]: {zmq_sock_server:#?}");
    let mut point_server_sock = ZmqPointSenderSocket::new(zmq_sock_server);

    // Server send message
    let send_msg_buf = "Hello";
    point_server_sock.zmq_send(send_msg_buf.as_bytes()).await?;

    // Client receive message
    let mut recv_msg_buf = [0_u8; 1024];
    let bytes_written = point_client_sock.zmq_receive(&mut recv_msg_buf).await?;
    let msg_buf = String::from_utf8(recv_msg_buf[..bytes_written].to_vec())
        .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    assert_eq!(msg_buf, "Hello");

    zmq_unbind(listener_type).await?;

    Ok(())
}
