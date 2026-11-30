use crate::{
    diagnostics::metrics::get_metrics,
    parse::parse_address,
    socket_types::{
        reconnection::ReconnectionPolicy, socket_heartbeat_config::SocketHeartBeatConfig,
    },
    zmq_error::ZmqError,
    zmq_socket::{ConnectionType, ZmqSocket},
};

pub async fn zmq_connect<Operation>(
    address: &impl AsRef<str>,
    heartbeat_config: Option<SocketHeartBeatConfig>,
    reconnection_policy: ReconnectionPolicy,
) -> Result<ZmqSocket<Operation>, ZmqError>
where
    Operation: std::fmt::Debug + Send + Sync,
{
    let comm_typ = parse_address(address)?;
    let zmq_connect_params = comm_typ.connect().await?;
    let (stream, socket_addr) = zmq_connect_params.params();

    tracing::debug!(
        "[ZMQ CONNECT]: stream: {stream:#?} connected to address: {:#?}",
        address.as_ref()
    );
    get_metrics().add_connections(1); // Update connection metrics

    Ok(ZmqSocket::new(
        stream,
        socket_addr,
        ConnectionType::Connect(comm_typ),
        heartbeat_config,
        reconnection_policy,
    )
    .await)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(feature = "fake_comm")]
    use crate::test_utils::get_fake_listener_with_address;
    use crate::{
        diagnostics::logging,
        operations::zmq_operations::{Pull, Push},
        test_utils::{get_tcp_listener_with_local_address, get_temp_path},
        zmq_accept::zmq_accept,
        zmq_bind::{zmq_bind, zmq_unbind},
    };
    use std::sync::Arc;

    #[tokio::test]
    async fn connect_tcp_address() -> Result<(), ZmqError> {
        logging::init_logging();

        let (listener, addr) = get_tcp_listener_with_local_address().await?;
        let client_sock = zmq_connect::<Pull>(&addr, None, ReconnectionPolicy::None).await?;
        tracing::debug!("Client Socket: {client_sock:#?}");
        assert!(addr.contains(&client_sock.socket_addr().address()?));

        let server_sock =
            zmq_accept::<Push>(Arc::clone(&listener), None, ReconnectionPolicy::None).await?;
        tracing::debug!("Server Socket: {server_sock:#?}");

        zmq_unbind(listener).await?;

        Ok(())
    }

    #[tokio::test]
    async fn connect_ipc_address() -> Result<(), ZmqError> {
        logging::init_logging();

        let (_temp_dir, temp_path) = get_temp_path()?;

        let listener = zmq_bind(&temp_path).await?;
        tracing::debug!("Listener: {listener:#?}");

        let client_sock = zmq_connect::<Pull>(&temp_path, None, ReconnectionPolicy::None).await?;
        tracing::debug!("Client Socket: {client_sock:#?}");
        assert!(temp_path.contains(&client_sock.socket_addr().address()?));

        let server_sock =
            zmq_accept::<Push>(Arc::clone(&listener), None, ReconnectionPolicy::None).await?;
        tracing::debug!("Server Socket: {server_sock:#?}");

        zmq_unbind(listener).await?;

        Ok(())
    }

    #[tokio::test]
    #[cfg(feature = "fake_comm")]
    async fn connect_fake_tcp_address() -> Result<(), ZmqError> {
        logging::init_logging();

        let (listener, addr) = get_fake_listener_with_address().await?;
        let client_sock = zmq_connect::<Pull>(&addr, None, ReconnectionPolicy::None).await?;
        tracing::debug!("Client Socket: {client_sock:#?}");
        assert!(addr.contains(&client_sock.socket_addr().address()?));

        let server_sock =
            zmq_accept::<Push>(Arc::clone(&listener), None, ReconnectionPolicy::None).await?;
        tracing::debug!("Server Socket: {server_sock:#?}");

        zmq_unbind(listener).await?;

        Ok(())
    }
}
