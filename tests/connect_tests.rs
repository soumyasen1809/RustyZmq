mod common;

#[cfg(feature = "tls")]
use crate::common::test_tls::{FAKE_TLS_DOMAIN, INVALID_CERT_DANGER_ACCEPT, get_fake_identity};
use crate::common::{
    diagnostics::init_logging,
    sock_types::{TestCommTypes, TestIpc, TestTcp},
};
use rusty_zmq::{
    metrics_diagnostics,
    operations::zmq_operations::{Pull, Push},
    socket_types::reconnection::ReconnectionPolicy,
    zmq_accept::zmq_accept,
    zmq_bind::{zmq_bind, zmq_unbind},
    zmq_connect::zmq_connect,
    zmq_error::ZmqError,
};
use std::sync::Arc;

async fn connect_comm_address<T: TestCommTypes>() -> Result<(), ZmqError> {
    init_logging();

    let (_tmp_dir, addr) = T::test_address()?;
    tracing::debug!("{addr:#?}");

    // Server
    let listener_type = zmq_bind(&addr).await?;

    // Client
    let zmq_sock_client_fut = zmq_connect::<Pull>(
        &addr,
        None,
        ReconnectionPolicy::None,
        #[cfg(feature = "tls")]
        FAKE_TLS_DOMAIN,
        #[cfg(feature = "tls")]
        INVALID_CERT_DANGER_ACCEPT,
    );

    let zmq_sock_server_fut = zmq_accept::<Push>(
        Arc::clone(&listener_type),
        None,
        ReconnectionPolicy::None,
        #[cfg(feature = "tls")]
        get_fake_identity()?,
    );

    let (zmq_sock_client, zmq_sock_server) =
        tokio::try_join!(zmq_sock_client_fut, zmq_sock_server_fut)?;

    tracing::debug!("[ZMQ SOCKET] : {zmq_sock_client:#?}");
    assert!(addr.contains(&zmq_sock_client.socket_addr().address()?));

    tracing::debug!("[ZMQ SOCKET] : {zmq_sock_server:#?}");

    let metrics_output = metrics_diagnostics::write_metrics_to_prometheus()?;
    tracing::info!(%metrics_output);
    assert!(metrics_output.contains("# TYPE num_connections gauge"));
    assert!(metrics_output.contains("# TYPE num_heartbeat_failures counter"));
    assert!(metrics_output.contains("# TYPE num_reconnection_attempts counter"));

    zmq_unbind(listener_type).await?;

    Ok(())
}

#[tokio::test]
async fn test_connect_tcp_address() -> Result<(), ZmqError> {
    connect_comm_address::<TestTcp>().await
}

#[tokio::test]
async fn test_connect_ipc_address() -> Result<(), ZmqError> {
    connect_comm_address::<TestIpc>().await
}
