use crate::{
    parse::parse_address, socket_types::socket_heartbeat_config::SocketHeartBeatConfig,
    zmq_error::ZmqError, zmq_socket::ZmqSocket,
};

pub async fn zmq_connect<Operation>(
    address: &impl AsRef<str>,
    heartbeat_config: Option<SocketHeartBeatConfig>,
) -> Result<ZmqSocket<Operation>, ZmqError>
where
    Operation: std::fmt::Debug + Send + Sync,
{
    let comm_typ = parse_address(address)?;
    let stream = comm_typ.connect(heartbeat_config).await?;

    tracing::debug!(
        "[ZMQ CONNECT]: stream: {stream:#?} connected to address: {:#?}",
        address.as_ref()
    );

    Ok(stream)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        diagnostics::init_logging,
        operations::zmq_operations::{Pull, Push},
        test_utils::{get_tcp_listener_with_local_address, get_temp_path},
        zmq_bind::zmq_bind,
    };

    #[tokio::test]
    async fn connect_tcp_address() -> Result<(), ZmqError> {
        init_logging();

        let (listener, addr) = get_tcp_listener_with_local_address::<Push>().await?;
        let client_sock = zmq_connect::<Pull>(&addr, None).await?;
        tracing::debug!("Client Socket: {client_sock:#?}");
        assert!(addr.contains(&client_sock.socket_addr().address()?));

        let server_sock = listener.zmq_accept::<Push>(None).await?;
        tracing::debug!("Server Socket: {server_sock:#?}");

        Ok(())
    }

    #[tokio::test]
    async fn connect_ipc_address() -> Result<(), ZmqError> {
        init_logging();

        let (_temp_dir, temp_path) = get_temp_path()?;

        let listener = zmq_bind::<Push>(&temp_path).await?;
        tracing::debug!("Listener: {listener:#?}");

        let client_sock = zmq_connect::<Pull>(&temp_path, None).await?;
        tracing::debug!("Client Socket: {client_sock:#?}");
        assert!(temp_path.contains(&client_sock.socket_addr().address()?));

        let server_sock = listener.zmq_accept::<Push>(None).await?;
        tracing::debug!("Server Socket: {server_sock:#?}");

        Ok(())
    }
}
