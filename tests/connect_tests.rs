mod common;

use crate::common::{
    diagnostics::init_logging,
    generator::{test_ipc_address, test_tcp_address},
};
use rusty_zmq::{
    operations::zmq_operations::{Pull, Push},
    zmq_bind::{zmq_bind, zmq_unbind},
    zmq_connect::zmq_connect,
    zmq_error::ZmqError,
};

#[tokio::test]
async fn connect_tcp_address() -> Result<(), ZmqError> {
    init_logging();

    let tcp_addr = test_tcp_address();
    tracing::debug!("{tcp_addr:#?}");

    // Server
    let listener_type = zmq_bind::<Push>(&tcp_addr).await?;

    // Client
    let zmq_sock_client = zmq_connect::<Pull>(&tcp_addr).await?;
    tracing::debug!("[ZMQ SOCKET] : {zmq_sock_client:#?}");
    assert!(tcp_addr.contains(&zmq_sock_client.socket_addr().address()?));

    let zmq_sock_server = listener_type.zmq_accept::<Push>().await?;
    tracing::debug!("[ZMQ SOCKET] : {zmq_sock_server:#?}");

    zmq_unbind::<Push>(listener_type).await?;

    Ok(())
}

#[tokio::test]
async fn connect_ipc_address() -> Result<(), ZmqError> {
    init_logging();

    let (_dir, ipc_addr) = test_ipc_address()?;
    tracing::debug!("{ipc_addr:#?}");

    // Server
    let listener_type = zmq_bind::<Push>(&ipc_addr).await?;

    // Client
    let zmq_sock_client = zmq_connect::<Pull>(&ipc_addr).await?;
    tracing::debug!("[ZMQ SOCKET] : {zmq_sock_client:#?}");
    assert!(ipc_addr.contains(&zmq_sock_client.socket_addr().address()?));

    let zmq_sock_server = listener_type.zmq_accept::<Push>().await?;
    tracing::debug!("[ZMQ SOCKET] : {zmq_sock_server:#?}");

    zmq_unbind::<Push>(listener_type).await?;

    Ok(())
}
