mod common;

#[cfg(feature = "tls")]
use crate::common::test_tls::{FAKE_TLS_DOMAIN, INVALID_CERT_DANGER_ACCEPT, get_fake_identity};
use crate::common::{
    diagnostics::init_logging,
    sock_types::{TestCommTypes, TestIpc, TestTcp},
};
use rusty_zmq::{
    operations::{
        point_send_receive::{ZmqPointReceiverSocket, ZmqPointSenderSocket},
        zmq_operations::{PointReceive, PointSend},
    },
    socket_types::{
        reconnection::ReconnectionPolicy, socket_heartbeat_config::SocketHeartBeatConfig,
    },
    zmq_accept::zmq_accept,
    zmq_bind::{zmq_bind, zmq_unbind},
    zmq_connect::zmq_connect,
    zmq_error::ZmqError,
};
use std::{sync::Arc, time::Duration};

const TIMEOUT_DURATION: Duration = Duration::from_millis(1);
const NUM_FILLER_MESSAGES: usize = 11;
const FILLER_MSG: &[u8; 6] = b"FILLER";

async fn send_receive_comm<T: TestCommTypes>() -> Result<(), ZmqError> {
    init_logging();

    let (_tmp_dir, addr) = T::test_address()?;
    tracing::debug!("{addr:#?}");

    // Server
    let listener_type = zmq_bind(&addr).await?;

    // Client
    let zmq_sock_client_fut = zmq_connect::<PointReceive>(
        &addr,
        None,
        ReconnectionPolicy::None,
        #[cfg(feature = "tls")]
        FAKE_TLS_DOMAIN,
        #[cfg(feature = "tls")]
        INVALID_CERT_DANGER_ACCEPT,
    );

    let zmq_sock_server_fut = zmq_accept::<PointSend>(
        Arc::clone(&listener_type),
        None,
        ReconnectionPolicy::None,
        #[cfg(feature = "tls")]
        get_fake_identity()?,
    );

    let (zmq_sock_client, zmq_sock_server) =
        tokio::try_join!(zmq_sock_client_fut, zmq_sock_server_fut)?;

    tracing::debug!("[ZMQ SOCKET]: {zmq_sock_client:#?}");
    assert!(addr.contains(&zmq_sock_client.socket_addr().address()?));
    let mut point_client_sock = ZmqPointReceiverSocket::new(zmq_sock_client);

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
async fn test_send_receive_tcp() -> Result<(), ZmqError> {
    send_receive_comm::<TestTcp>().await
}

#[tokio::test]
async fn test_send_receive_ipc() -> Result<(), ZmqError> {
    send_receive_comm::<TestIpc>().await
}

async fn send_receive_timeout_comm<T: TestCommTypes>() -> Result<(), ZmqError> {
    init_logging();

    let (_tmp_dir, addr) = T::test_address()?;
    tracing::debug!("{addr:#?}");

    // Server
    let listener_type = zmq_bind(&addr).await?;

    // Client
    let zmq_sock_client_fut = zmq_connect::<PointReceive>(
        &addr,
        None,
        ReconnectionPolicy::None,
        #[cfg(feature = "tls")]
        FAKE_TLS_DOMAIN,
        #[cfg(feature = "tls")]
        INVALID_CERT_DANGER_ACCEPT,
    );

    let zmq_sock_server_fut = zmq_accept::<PointSend>(
        Arc::clone(&listener_type),
        None,
        ReconnectionPolicy::None,
        #[cfg(feature = "tls")]
        get_fake_identity()?,
    );

    let (mut zmq_sock_client, _server_sock) =
        tokio::try_join!(zmq_sock_client_fut, zmq_sock_server_fut)?;

    zmq_sock_client.set_receive_timeout(TIMEOUT_DURATION);
    tracing::debug!("[ZMQ SOCKET]: {zmq_sock_client:#?}");
    assert!(addr.contains(&zmq_sock_client.socket_addr().address()?));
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
async fn test_send_receive_timeout_tcp() -> Result<(), ZmqError> {
    send_receive_timeout_comm::<TestTcp>().await
}

#[tokio::test]
async fn test_send_receive_timeout_ipc() -> Result<(), ZmqError> {
    send_receive_timeout_comm::<TestIpc>().await
}

async fn send_receive_heartbeat_exponential_retry<T: TestCommTypes>() -> Result<(), ZmqError> {
    init_logging();

    let (_tmp_dir, addr) = T::test_address()?;
    tracing::debug!("{addr:#?}");

    // Server
    let listener_type = zmq_bind(&addr).await?;

    // Client
    let zmq_sock_client_fut = zmq_connect::<PointReceive>(
        &addr,
        None,
        ReconnectionPolicy::None,
        #[cfg(feature = "tls")]
        FAKE_TLS_DOMAIN,
        #[cfg(feature = "tls")]
        INVALID_CERT_DANGER_ACCEPT,
    );

    let mut server_heartbeat_config = SocketHeartBeatConfig::new();
    server_heartbeat_config.set_heartbeat_timeout(Duration::from_millis(100));
    server_heartbeat_config.set_reconnection_backoff(Duration::from_millis(5));
    server_heartbeat_config.set_heartbeat_skip_cutoff(2);
    let zmq_sock_server_fut = zmq_accept::<PointSend>(
        Arc::clone(&listener_type),
        Some(server_heartbeat_config),
        ReconnectionPolicy::None,
        #[cfg(feature = "tls")]
        get_fake_identity()?,
    );

    let (zmq_sock_client, zmq_sock_server) =
        tokio::try_join!(zmq_sock_client_fut, zmq_sock_server_fut)?;

    tracing::debug!("[ZMQ SOCKET]: {zmq_sock_client:#?}");
    assert!(addr.contains(&zmq_sock_client.socket_addr().address()?));
    let mut point_client_sock = ZmqPointReceiverSocket::new(zmq_sock_client);

    tracing::debug!("[ZMQ SOCKET]: {zmq_sock_server:#?}");
    let mut point_server_sock = ZmqPointSenderSocket::new(zmq_sock_server);

    // Server send message - Initial connection check
    let send_msg_buf = "Hello";
    point_server_sock.zmq_send(send_msg_buf.as_bytes()).await?;

    // Client receive message - Initial connection check
    let mut recv_msg_buf = [0_u8; 1024];
    let bytes_written = point_client_sock.zmq_receive(&mut recv_msg_buf).await?;
    let msg_buf = String::from_utf8(recv_msg_buf[..bytes_written].to_vec())
        .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    assert_eq!(msg_buf, "Hello");

    // Fill up the channel capacity
    // Stop consuming messages on the client.
    // Fill its incoming-message channel.
    // This blocks the client's connection handler when the channel is full.
    for _ in 0..NUM_FILLER_MESSAGES {
        point_server_sock.zmq_send(FILLER_MSG).await?;
    }

    // Wait for 1 sec to finish exponential backoff
    tokio::time::sleep(Duration::from_secs(1)).await;
    // Heartbeat should not continue any further
    assert!(point_server_sock.zmq_send(b"after-timeout").await.is_err());

    zmq_unbind(listener_type).await?;

    Ok(())
}

#[tokio::test]
async fn test_send_receive_heartbeat_exponential_retry_tcp() -> Result<(), ZmqError> {
    send_receive_heartbeat_exponential_retry::<TestTcp>().await
}

#[tokio::test]
async fn test_send_receive_heartbeat_exponential_retry_ipc() -> Result<(), ZmqError> {
    send_receive_heartbeat_exponential_retry::<TestIpc>().await
}

async fn send_receive_reconnection<T: TestCommTypes>() -> Result<(), ZmqError> {
    init_logging();

    let (_tmp_dir, addr) = T::test_address()?;
    tracing::debug!("{addr:#?}");

    // Server
    let listener_type = zmq_bind(&addr).await?;

    // Client
    let zmq_sock_client_fut = zmq_connect::<PointReceive>(
        &addr,
        None,
        ReconnectionPolicy::Once,
        #[cfg(feature = "tls")]
        FAKE_TLS_DOMAIN,
        #[cfg(feature = "tls")]
        INVALID_CERT_DANGER_ACCEPT,
    );

    let mut server_heartbeat_config = SocketHeartBeatConfig::new();
    server_heartbeat_config.set_heartbeat_timeout(Duration::from_millis(100));
    server_heartbeat_config.set_reconnection_backoff(Duration::from_millis(5));
    server_heartbeat_config.set_heartbeat_skip_cutoff(2);
    let zmq_sock_server_fut = zmq_accept::<PointSend>(
        Arc::clone(&listener_type),
        Some(server_heartbeat_config),
        ReconnectionPolicy::Once,
        #[cfg(feature = "tls")]
        get_fake_identity()?,
    );

    let (zmq_sock_client, zmq_sock_server) =
        tokio::try_join!(zmq_sock_client_fut, zmq_sock_server_fut)?;

    tracing::debug!("[ZMQ SOCKET]: {zmq_sock_client:#?}");
    assert!(addr.contains(&zmq_sock_client.socket_addr().address()?));
    let mut point_client_sock = ZmqPointReceiverSocket::new(zmq_sock_client);

    tracing::debug!("[ZMQ SOCKET]: {zmq_sock_server:#?}");
    let mut point_server_sock = ZmqPointSenderSocket::new(zmq_sock_server);

    // Server send message - Initial connection check
    let send_msg_buf = "Hello";
    point_server_sock.zmq_send(send_msg_buf.as_bytes()).await?;

    // Client receive message - Initial connection check
    let mut recv_msg_buf = [0_u8; 1024];
    let bytes_written = point_client_sock.zmq_receive(&mut recv_msg_buf).await?;
    let msg_buf = String::from_utf8(recv_msg_buf[..bytes_written].to_vec())
        .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    assert_eq!(msg_buf, "Hello");

    // Fill up the channel capacity
    // Stop consuming messages on the client.
    // Fill its incoming-message channel.
    // This blocks the client's connection handler when the channel is full.
    for _ in 0..NUM_FILLER_MESSAGES {
        point_server_sock.zmq_send(FILLER_MSG).await?;
    }

    // Wait for 1 sec to finish exponential backoff
    tokio::time::sleep(Duration::from_secs(1)).await;
    // Heartbeat should start again after reconnection attempt and successful
    let send_msg_buf = "HelloAgain";
    point_server_sock.zmq_send(send_msg_buf.as_bytes()).await?;

    // Client receive message - Initial connection check
    let mut recv_msg_buf = [0_u8; 1024];
    let bytes_written = point_client_sock.zmq_receive(&mut recv_msg_buf).await?;
    let msg_buf = String::from_utf8(recv_msg_buf[..bytes_written].to_vec())
        .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    assert_eq!(msg_buf, String::from_utf8_lossy(FILLER_MSG)); // After reconnection the old messages stuck in the channel are sent - so we expect seeing the FILLER_MSG

    zmq_unbind(listener_type).await?;

    Ok(())
}

#[tokio::test]
async fn test_send_receive_reconnection_tcp() -> Result<(), ZmqError> {
    send_receive_reconnection::<TestTcp>().await
}

#[tokio::test]
async fn test_send_receive_reconnection_ipc() -> Result<(), ZmqError> {
    send_receive_reconnection::<TestIpc>().await
}

async fn send_receive_drop_client<T: TestCommTypes>() -> Result<(), ZmqError> {
    init_logging();

    let (_tmp_dir, addr) = T::test_address()?;
    tracing::debug!("{addr:#?}");

    // Server
    let listener_type = zmq_bind(&addr).await?;

    // Client
    let zmq_sock_client_fut = zmq_connect::<PointReceive>(
        &addr,
        None,
        ReconnectionPolicy::None,
        #[cfg(feature = "tls")]
        FAKE_TLS_DOMAIN,
        #[cfg(feature = "tls")]
        INVALID_CERT_DANGER_ACCEPT,
    );

    let zmq_sock_server_fut = zmq_accept::<PointSend>(
        Arc::clone(&listener_type),
        None,
        ReconnectionPolicy::None,
        #[cfg(feature = "tls")]
        get_fake_identity()?,
    );

    let (zmq_sock_client, zmq_sock_server) =
        tokio::try_join!(zmq_sock_client_fut, zmq_sock_server_fut)?;

    tracing::debug!("[ZMQ SOCKET]: {zmq_sock_client:#?}");
    assert!(addr.contains(&zmq_sock_client.socket_addr().address()?));
    let point_client_sock = ZmqPointReceiverSocket::new(zmq_sock_client);

    tracing::debug!("[ZMQ SOCKET]: {zmq_sock_server:#?}");
    let mut point_server_sock = ZmqPointSenderSocket::new(zmq_sock_server);

    // Server send message
    let send_msg_buf = "Hello";
    point_server_sock.zmq_send(send_msg_buf.as_bytes()).await?;

    // Disconnect client
    drop(point_client_sock);

    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(point_server_sock.zmq_send(b"Hello").await.is_err());

    zmq_unbind(listener_type).await?;

    Ok(())
}

#[tokio::test]
async fn test_send_receive_drop_client_tcp() -> Result<(), ZmqError> {
    send_receive_drop_client::<TestTcp>().await
}

#[tokio::test]
async fn test_send_drop_client_ipc() -> Result<(), ZmqError> {
    send_receive_drop_client::<TestIpc>().await
}
