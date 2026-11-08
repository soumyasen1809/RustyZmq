mod common;

use crate::common::{
    diagnostics::init_logging,
    generator::{test_ipc_address, test_tcp_address},
};
use rusty_zmq::{
    operations::{
        pub_sub::{ZmqPublisherSocket, ZmqSubscriberSocket},
        zmq_operations::{Pub, Sub},
    },
    zmq_bind::{zmq_bind, zmq_unbind},
    zmq_connect::zmq_connect,
    zmq_error::ZmqError,
};
use std::sync::Arc;
use tokio::{sync::Mutex, task::JoinHandle};

#[tokio::test]
async fn pub_sub_tcp_socket() -> Result<(), ZmqError> {
    init_logging();

    let tcp_addr = test_tcp_address();
    tracing::debug!("{tcp_addr:#?}");

    // Server
    let listener_type = zmq_bind::<Pub>(&tcp_addr).await?;
    let mut push_sock = ZmqPublisherSocket::new();

    // Client - 1
    let zmq_sock_client1 = zmq_connect::<Sub>(&tcp_addr).await?;
    let mut pull_sock1 = ZmqSubscriberSocket::new(zmq_sock_client1);
    pull_sock1.subscribe_topic("TOPIC1").await?;

    let zmq_sock_server = listener_type.zmq_accept().await?;
    push_sock.add_subscriber(zmq_sock_server).await?;

    // Client - 2
    let zmq_sock_client2 = zmq_connect::<Sub>(&tcp_addr).await?;
    let mut pull_sock2 = ZmqSubscriberSocket::new(zmq_sock_client2);
    pull_sock2.subscribe_topic("TOPIC2").await?;

    let zmq_sock_server = listener_type.zmq_accept().await?;
    push_sock.add_subscriber(zmq_sock_server).await?;

    // Client - 3
    let zmq_sock_client3 = zmq_connect::<Sub>(&tcp_addr).await?;
    let mut pull_sock3 = ZmqSubscriberSocket::new(zmq_sock_client3);
    pull_sock3.subscribe_topic("TOPIC3").await?; // TODO: Comment this line so that pull_sock3 does not subscribe to anything

    let zmq_sock_server = listener_type.zmq_accept().await?;
    let subscriber_id = push_sock.add_subscriber(zmq_sock_server).await?;

    // Server publish message
    let send_msg_buf = "Hello1";
    let topic = "TOPIC1";
    push_sock
        .zmq_publish(topic, send_msg_buf.as_bytes())
        .await?;

    // Client - 1 subscribe message
    let mut recv_msg_buf = [0_u8; 1024];
    let msg_buf = pull_sock1.zmq_subscribe(&mut recv_msg_buf).await?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    let msg_buf = msg_buf.ok_or(ZmqError::ReceiveError(
        "Subscribed msg not received".to_string(),
    ))?;
    assert_eq!(msg_buf, "Hello1".as_bytes());

    // Server publish message
    let send_msg_buf = "Hello2";
    let topic = "TOPIC2";
    push_sock
        .zmq_publish(topic, send_msg_buf.as_bytes())
        .await?;

    // Client - 2 subscribe message
    let mut recv_msg_buf = [0_u8; 1024];
    let msg_buf = pull_sock2.zmq_subscribe(&mut recv_msg_buf).await?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    let msg_buf = msg_buf.ok_or(ZmqError::ReceiveError(
        "Subscribed msg not received".to_string(),
    ))?;
    assert_eq!(msg_buf, "Hello2".as_bytes());

    // Server publish message
    let send_msg_buf = "Hello3";
    let topic = "TOPIC3";
    push_sock
        .zmq_publish(topic, send_msg_buf.as_bytes())
        .await?;

    // Client - 3 subscribe message
    let mut recv_msg_buf = [0_u8; 1024];
    let msg_buf = pull_sock3.zmq_subscribe(&mut recv_msg_buf).await?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    let msg_buf = msg_buf.ok_or(ZmqError::ReceiveError(
        "Subscribed msg not received".to_string(),
    ))?;
    assert_eq!(msg_buf, "Hello3".as_bytes());

    // Unsubscribe and remove Client 3
    pull_sock3.unsubscribe_topic().await?;
    push_sock.remove_subscriber(subscriber_id).await?;

    let mut recv_msg_buf = [0_u8; 1024];
    let msg_buf = pull_sock3.zmq_subscribe(&mut recv_msg_buf).await?;
    tracing::debug!("[ZMQ RECV]: Msg received after removal: {msg_buf:#?}");
    assert_eq!(msg_buf, None);

    zmq_unbind::<Pub>(&tcp_addr).await?;

    Ok(())
}

#[tokio::test]
async fn pub_sub_ipc_socket() -> Result<(), ZmqError> {
    init_logging();

    let (_dir, ipc_addr) = test_ipc_address()?;
    tracing::debug!("{ipc_addr:#?}");

    // Server
    let listener_type = zmq_bind::<Pub>(&ipc_addr).await?;
    let mut push_sock = ZmqPublisherSocket::new();

    // Client - 1
    let zmq_sock_client1 = zmq_connect::<Sub>(&ipc_addr).await?;
    let mut pull_sock1 = ZmqSubscriberSocket::new(zmq_sock_client1);
    pull_sock1.subscribe_topic("TOPIC1").await?;

    let zmq_sock_server = listener_type.zmq_accept().await?;
    push_sock.add_subscriber(zmq_sock_server).await?;

    // Client - 2
    let zmq_sock_client2 = zmq_connect::<Sub>(&ipc_addr).await?;
    let mut pull_sock2 = ZmqSubscriberSocket::new(zmq_sock_client2);
    pull_sock2.subscribe_topic("TOPIC2").await?;

    let zmq_sock_server = listener_type.zmq_accept().await?;
    push_sock.add_subscriber(zmq_sock_server).await?;

    // Client - 3
    let zmq_sock_client3 = zmq_connect::<Sub>(&ipc_addr).await?;
    let mut pull_sock3 = ZmqSubscriberSocket::new(zmq_sock_client3);
    pull_sock3.subscribe_topic("TOPIC3").await?; // TODO: Comment this line so that pull_sock3 does not subscribe to anything

    let zmq_sock_server = listener_type.zmq_accept().await?;
    let subscriber_id = push_sock.add_subscriber(zmq_sock_server).await?;

    // Server publish message
    let send_msg_buf = "Hello1";
    let topic = "TOPIC1";
    push_sock
        .zmq_publish(topic, send_msg_buf.as_bytes())
        .await?;

    // Client - 1 subscribe message
    let mut recv_msg_buf = [0_u8; 1024];
    let msg_buf = pull_sock1.zmq_subscribe(&mut recv_msg_buf).await?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    let msg_buf = msg_buf.ok_or(ZmqError::ReceiveError(
        "Subscribed msg not received".to_string(),
    ))?;
    assert_eq!(msg_buf, "Hello1".as_bytes());

    // Server publish message
    let send_msg_buf = "Hello2";
    let topic = "TOPIC2";
    push_sock
        .zmq_publish(topic, send_msg_buf.as_bytes())
        .await?;

    // Client - 2 subscribe message
    let mut recv_msg_buf = [0_u8; 1024];
    let msg_buf = pull_sock2.zmq_subscribe(&mut recv_msg_buf).await?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    let msg_buf = msg_buf.ok_or(ZmqError::ReceiveError(
        "Subscribed msg not received".to_string(),
    ))?;
    assert_eq!(msg_buf, "Hello2".as_bytes());

    // Server publish message
    let send_msg_buf = "Hello3";
    let topic = "TOPIC3";
    push_sock
        .zmq_publish(topic, send_msg_buf.as_bytes())
        .await?;

    // Client - 3 subscribe message
    let mut recv_msg_buf = [0_u8; 1024];
    let msg_buf = pull_sock3.zmq_subscribe(&mut recv_msg_buf).await?;
    tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
    let msg_buf = msg_buf.ok_or(ZmqError::ReceiveError(
        "Subscribed msg not received".to_string(),
    ))?;
    assert_eq!(msg_buf, "Hello3".as_bytes());

    // Unsubscribe and remove Client 3
    pull_sock3.unsubscribe_topic().await?;
    push_sock.remove_subscriber(subscriber_id).await?;

    let mut recv_msg_buf = [0_u8; 1024];
    let msg_buf = pull_sock3.zmq_subscribe(&mut recv_msg_buf).await?;
    tracing::debug!("[ZMQ RECV]: Msg received after removal: {msg_buf:#?}");
    assert_eq!(msg_buf, None);

    zmq_unbind::<Pub>(&ipc_addr).await?;

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pub_sub_tcp_concurrent() -> Result<(), ZmqError> {
    init_logging();

    let tcp_addr = test_tcp_address();
    tracing::debug!("{tcp_addr:#?}");

    // Server
    let listener_type = Arc::new(zmq_bind::<Pub>(&tcp_addr).await?);
    let push_sock = Arc::new(Mutex::new(ZmqPublisherSocket::new()));

    let listener_clone = Arc::clone(&listener_type);
    let push_sock_clone = Arc::clone(&push_sock);
    let tcp_addr_clone = tcp_addr.clone();
    let handle_client1: JoinHandle<Result<(), ZmqError>> = tokio::spawn(async move {
        // Client - 1
        let zmq_sock_client1 = zmq_connect::<Sub>(&tcp_addr_clone).await?;
        let mut pull_sock1 = ZmqSubscriberSocket::new(zmq_sock_client1);
        pull_sock1.subscribe_topic("TOPIC1").await?;

        let zmq_sock_server = listener_clone.zmq_accept().await?;
        {
            let mut guard = push_sock_clone.lock().await;
            guard.add_subscriber(zmq_sock_server).await?;
        }

        // Server publish message
        let send_msg_buf = "Hello1";
        let topic = "TOPIC1";
        {
            let mut guard = push_sock_clone.lock().await;
            guard.zmq_publish(topic, send_msg_buf.as_bytes()).await?;
        }

        // Client - 1 subscribe message
        let mut recv_msg_buf = [0_u8; 1024];
        let msg_buf = pull_sock1.zmq_subscribe(&mut recv_msg_buf).await?;
        tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
        let msg_buf = msg_buf.ok_or(ZmqError::ReceiveError(
            "Subscribed msg not received".to_string(),
        ))?;
        assert_eq!(msg_buf, "Hello1".as_bytes());

        Ok(())
    });

    let listener_clone = Arc::clone(&listener_type);
    let push_sock_clone = Arc::clone(&push_sock);
    let tcp_addr_clone = tcp_addr.clone();
    let handle_client2: JoinHandle<Result<(), ZmqError>> = tokio::spawn(async move {
        // Client - 2
        let zmq_sock_client2 = zmq_connect::<Sub>(&tcp_addr_clone).await?;
        let mut pull_sock2 = ZmqSubscriberSocket::new(zmq_sock_client2);
        pull_sock2.subscribe_topic("TOPIC2").await?;

        let zmq_sock_server = listener_clone.zmq_accept().await?;
        {
            let mut guard = push_sock_clone.lock().await;
            guard.add_subscriber(zmq_sock_server).await?;
        }

        // Server publish message
        let send_msg_buf = "Hello2";
        let topic = "TOPIC2";
        {
            let mut guard = push_sock_clone.lock().await;
            guard.zmq_publish(topic, send_msg_buf.as_bytes()).await?;
        }

        // Client - 2 subscribe message
        let mut recv_msg_buf = [0_u8; 1024];
        let msg_buf = pull_sock2.zmq_subscribe(&mut recv_msg_buf).await?;
        tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
        let msg_buf = msg_buf.ok_or(ZmqError::ReceiveError(
            "Subscribed msg not received".to_string(),
        ))?;
        assert_eq!(msg_buf, "Hello2".as_bytes());

        Ok(())
    });

    let listener_clone = Arc::clone(&listener_type);
    let push_sock_clone = Arc::clone(&push_sock);
    let tcp_addr_clone = tcp_addr.clone();
    let handle_client3: JoinHandle<Result<(), ZmqError>> = tokio::spawn(async move {
        // Client - 3
        let zmq_sock_client3 = zmq_connect::<Sub>(&tcp_addr_clone).await?;
        let mut pull_sock3 = ZmqSubscriberSocket::new(zmq_sock_client3);
        pull_sock3.subscribe_topic("TOPIC3").await?; // TODO: Comment this line so that pull_sock3 does not subscribe to anything

        let zmq_sock_server = listener_clone.zmq_accept().await?;
        let subscriber_id = {
            let mut guard = push_sock_clone.lock().await;
            guard.add_subscriber(zmq_sock_server).await?
        };

        // Server publish message
        let send_msg_buf = "Hello3";
        let topic = "TOPIC3";
        {
            let mut guard = push_sock_clone.lock().await;
            guard.zmq_publish(topic, send_msg_buf.as_bytes()).await?;
        }

        // Client - 3 subscribe message
        let mut recv_msg_buf = [0_u8; 1024];
        let msg_buf = pull_sock3.zmq_subscribe(&mut recv_msg_buf).await?;
        tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
        let msg_buf = msg_buf.ok_or(ZmqError::ReceiveError(
            "Subscribed msg not received".to_string(),
        ))?;
        assert_eq!(msg_buf, "Hello3".as_bytes());

        // Unsubscribe and remove Client 3
        pull_sock3.unsubscribe_topic().await?;
        {
            let mut guard = push_sock_clone.lock().await;
            guard.remove_subscriber(subscriber_id).await?;
        }

        let mut recv_msg_buf = [0_u8; 1024];
        let msg_buf = pull_sock3.zmq_subscribe(&mut recv_msg_buf).await?;
        tracing::debug!("[ZMQ RECV]: Msg received after removal: {msg_buf:#?}");
        assert_eq!(msg_buf, None);

        Ok(())
    });

    handle_client1.await.map_err(ZmqError::JoinHandleError)??;
    handle_client2.await.map_err(ZmqError::JoinHandleError)??;
    handle_client3.await.map_err(ZmqError::JoinHandleError)??;

    zmq_unbind::<Pub>(&tcp_addr).await?;

    Ok(())
}
