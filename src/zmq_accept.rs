use crate::{
    socket_types::{
        listener::ListenerType, reconnection::ReconnectionPolicy,
        socket_heartbeat_config::SocketHeartBeatConfig,
    },
    zmq_error::ZmqError,
    zmq_socket::{ConnectionType, ZmqSocket},
};
use std::sync::Arc;

pub async fn zmq_accept<Operation>(
    listener: Arc<ListenerType>,
    heartbeat_config: Option<SocketHeartBeatConfig>,
    reconnection_policy: ReconnectionPolicy,
) -> Result<ZmqSocket<Operation>, ZmqError>
where
    Operation: std::fmt::Debug + Send + Sync,
{
    let zmq_connect_params = listener.zmq_accept().await?;
    let (stream, socket_addr) = zmq_connect_params.params();

    tracing::debug!("[ZMQ CONNECT]: stream: {stream:#?} connected to address: {socket_addr:#?}",);

    Ok(ZmqSocket::new(
        stream,
        socket_addr,
        ConnectionType::Accept(listener),
        heartbeat_config,
        reconnection_policy,
    )
    .await)
}
