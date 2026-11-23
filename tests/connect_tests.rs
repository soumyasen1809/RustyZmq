mod common;

use std::sync::Arc;

use crate::common::{
    diagnostics::init_logging,
    sock_types::{TestCommTypes, TestIpc, TestTcp},
};
use rusty_zmq::{
    operations::zmq_operations::{Pull, Push},
    zmq_accept::zmq_accept,
    zmq_bind::{zmq_bind, zmq_unbind},
    zmq_connect::zmq_connect,
    zmq_error::ZmqError,
};

async fn connect_comm_address<T: TestCommTypes>() -> Result<(), ZmqError> {
    init_logging();

    let (_tmp_dir, addr) = T::test_address()?;
    tracing::debug!("{addr:#?}");

    // Server
    let listener_type = zmq_bind(&addr).await?;

    // Client
    let zmq_sock_client = zmq_connect::<Pull>(&addr, None).await?;
    tracing::debug!("[ZMQ SOCKET] : {zmq_sock_client:#?}");
    assert!(addr.contains(&zmq_sock_client.socket_addr().address()?));

    let zmq_sock_server = zmq_accept::<Push>(Arc::clone(&listener_type), None).await?;
    tracing::debug!("[ZMQ SOCKET] : {zmq_sock_server:#?}");

    zmq_unbind(
        Arc::into_inner(listener_type)
            .ok_or(ZmqError::BindError("Listener type not present".to_string()))?,
    )
    .await?;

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
