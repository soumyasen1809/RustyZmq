mod common;

#[cfg(feature = "tls")]
use crate::common::test_tls::{FAKE_TLS_DOMAIN, INVALID_CERT_DANGER_ACCEPT, get_fake_identity};
use crate::common::{
    diagnostics::init_logging,
    sock_types::{TestCommTypes, TestIpc, TestTcp},
};
use rusty_zmq::{
    operations::{
        pub_sub::{ZmqPublisherSocket, ZmqSubscriberSocket},
        zmq_operations::{Pub, Sub},
    },
    socket_types::reconnection::ReconnectionPolicy,
    zmq_accept::zmq_accept,
    zmq_bind::{zmq_bind, zmq_unbind},
    zmq_connect::zmq_connect,
    zmq_error::ZmqError,
};
use std::sync::Arc;
use tokio::sync::Mutex;

async fn pub_sub_comm_socket<T: TestCommTypes>() -> Result<(), ZmqError> {
    init_logging();

    let (_tmp_dir, addr) = T::test_address()?;
    tracing::debug!("{addr:#?}");

    // Server
    let listener_type = zmq_bind(&addr).await?;
    let mut push_sock = ZmqPublisherSocket::new();

    // Client - 1
    let zmq_sock_client1_fut = zmq_connect::<Sub>(
        &addr,
        None,
        ReconnectionPolicy::None,
        #[cfg(feature = "tls")]
        FAKE_TLS_DOMAIN,
        #[cfg(feature = "tls")]
        INVALID_CERT_DANGER_ACCEPT,
    );

    let zmq_sock_server_fut = zmq_accept::<Pub>(
        Arc::clone(&listener_type),
        None,
        ReconnectionPolicy::None,
        #[cfg(feature = "tls")]
        get_fake_identity()?,
    );

    let (zmq_sock_client1, zmq_sock_server) =
        tokio::try_join!(zmq_sock_client1_fut, zmq_sock_server_fut)?;

    let mut pull_sock1 = ZmqSubscriberSocket::new(zmq_sock_client1);
    pull_sock1.subscribe_topic("TOPIC1").await?;

    push_sock.add_subscriber(zmq_sock_server).await?;

    // Client - 2
    let zmq_sock_client2_fut = zmq_connect::<Sub>(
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

    let mut pull_sock2 = ZmqSubscriberSocket::new(zmq_sock_client2);
    pull_sock2.subscribe_topic("TOPIC2").await?;

    push_sock.add_subscriber(zmq_sock_server).await?;

    // Client - 3
    let zmq_sock_client3_fut = zmq_connect::<Sub>(
        &addr,
        None,
        ReconnectionPolicy::None,
        #[cfg(feature = "tls")]
        FAKE_TLS_DOMAIN,
        #[cfg(feature = "tls")]
        INVALID_CERT_DANGER_ACCEPT,
    );

    let zmq_sock_server_fut = zmq_accept(
        listener_type,
        None,
        ReconnectionPolicy::None,
        #[cfg(feature = "tls")]
        get_fake_identity()?,
    );

    let (zmq_sock_client3, zmq_sock_server) =
        tokio::try_join!(zmq_sock_client3_fut, zmq_sock_server_fut)?;

    let mut pull_sock3 = ZmqSubscriberSocket::new(zmq_sock_client3);
    pull_sock3.subscribe_topic("TOPIC3").await?; // TODO: Comment this line so that pull_sock3 does not subscribe to anything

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

    // zmq_unbind(listener_type).await?;

    Ok(())
}

#[tokio::test]
async fn test_pub_sub_tcp_socket() -> Result<(), ZmqError> {
    pub_sub_comm_socket::<TestTcp>().await
}

#[tokio::test]
async fn test_pub_sub_ipc_socket() -> Result<(), ZmqError> {
    pub_sub_comm_socket::<TestIpc>().await
}

async fn pub_sub_comm_concurrent<T: TestCommTypes>() -> Result<(), ZmqError> {
    const NUM_TEST_CLIENTS: usize = 3;
    init_logging();

    let (_tmp_dir, addr) = T::test_address()?;
    tracing::debug!("{addr:#?}");

    // Server
    let listener_type = zmq_bind(&addr).await?;
    let push_sock = Arc::new(Mutex::new(ZmqPublisherSocket::new()));

    let mut all_subscribers = Vec::with_capacity(NUM_TEST_CLIENTS);
    for _ in 0..NUM_TEST_CLIENTS {
        // Client - client_id
        let zmq_sock_client_fut = zmq_connect::<Sub>(
            &addr,
            None,
            ReconnectionPolicy::None,
            #[cfg(feature = "tls")]
            FAKE_TLS_DOMAIN,
            #[cfg(feature = "tls")]
            true,
        );

        let zmq_sock_server_fut = zmq_accept::<Pub>(
            Arc::clone(&listener_type),
            None,
            ReconnectionPolicy::None,
            #[cfg(feature = "tls")]
            get_fake_identity()?,
        );

        let (zmq_sock_client, zmq_sock_server) =
            tokio::try_join!(zmq_sock_client_fut, zmq_sock_server_fut)?;

        let mut pull_sock = ZmqSubscriberSocket::new(zmq_sock_client);
        pull_sock.subscribe_topic("TOPIC").await?;

        let subscriber_id = {
            let mut guard = push_sock.lock().await;
            guard.add_subscriber(zmq_sock_server).await?
        };

        all_subscribers.push((subscriber_id, pull_sock));
    }

    // Clients - concurrent handling
    let mut all_handles = Vec::with_capacity(NUM_TEST_CLIENTS);
    for (subscriber_id, mut sock) in all_subscribers {
        let handle = tokio::spawn(async move {
            // Client - subscribe message
            let mut recv_msg_buf = [0_u8; 1024];
            let msg_buf = sock.zmq_subscribe(&mut recv_msg_buf).await?;
            tracing::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
            let msg_buf = msg_buf.ok_or(ZmqError::ReceiveError(
                "Subscribed msg not received".to_string(),
            ))?;
            assert_eq!(msg_buf, "Hello".as_bytes());
            Ok::<_, ZmqError>((subscriber_id, sock))
        });

        all_handles.push(handle);
    }

    // Server publish message
    let send_msg_buf = "Hello";
    let topic = "TOPIC";
    {
        let mut guard = push_sock.lock().await;
        guard.zmq_publish(topic, send_msg_buf.as_bytes()).await?;
    }

    let mut completed_subscribers = Vec::with_capacity(NUM_TEST_CLIENTS);
    for h in all_handles {
        let val = h
            .await
            .map_err(|e| ZmqError::JoinHandleError(e.to_string()))??;
        completed_subscribers.push(val);
    }

    // Unsubscribe and remove last client
    let (last_subscriber_id, mut last_subscriber) =
        completed_subscribers
            .pop()
            .ok_or(ZmqError::SubscriberError(
                "Subscribers did not complete".to_string(),
            ))?;
    last_subscriber.unsubscribe_topic().await?;
    {
        let mut guard = push_sock.lock().await;
        guard.remove_subscriber(last_subscriber_id.clone()).await?;
    }

    let mut recv_msg_buf = [0_u8; 1024];
    let msg_buf = last_subscriber.zmq_subscribe(&mut recv_msg_buf).await?;
    tracing::debug!("[ZMQ RECV]: Msg received after removal: {msg_buf:#?}");
    assert_eq!(msg_buf, None);

    zmq_unbind(listener_type).await?;

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_pub_sub_tcp_concurrent() -> Result<(), ZmqError> {
    pub_sub_comm_concurrent::<TestTcp>().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_pub_sub_ipc_concurrent() -> Result<(), ZmqError> {
    pub_sub_comm_concurrent::<TestIpc>().await
}
