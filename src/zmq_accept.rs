#[cfg(feature = "tls")]
use crate::socket_types::stream::stream_type::StreamType;
use crate::{
    diagnostics::metrics::get_metrics,
    socket_types::{
        listener::ListenerType, reconnection::ReconnectionPolicy,
        socket_heartbeat_config::SocketHeartBeatConfig,
    },
    zmq_error::ZmqError,
    zmq_socket::{ConnectionType, ZmqSocket},
};
use std::sync::Arc;
#[cfg(feature = "tls")]
use tokio_native_tls::{TlsAcceptor, native_tls};

pub async fn zmq_accept<Operation>(
    listener: Arc<ListenerType>,
    heartbeat_config: Option<SocketHeartBeatConfig>,
    reconnection_policy: ReconnectionPolicy,
    #[cfg(feature = "tls")] identity: native_tls::Identity,
) -> Result<ZmqSocket<Operation>, ZmqError>
where
    Operation: std::fmt::Debug + Send + Sync,
{
    let zmq_connect_params = listener.zmq_accept().await?;
    let (stream, socket_addr) = zmq_connect_params.params();

    #[cfg(feature = "tls")]
    let stream = {
        match stream {
            StreamType::TcpStream(tcp) => {
                let tls_acceptor = get_tls_acceptor(identity).await?;
                let acceptor = tls_acceptor
                    .accept(tcp)
                    .await
                    .map_err(|e| ZmqError::TlsError(e.to_string()))?;
                StreamType::TlsTcpStream(acceptor)
            }
            StreamType::UnixStream(unix) => {
                let tls_acceptor = get_tls_acceptor(identity).await?;
                let acceptor = tls_acceptor
                    .accept(unix)
                    .await
                    .map_err(|e| ZmqError::TlsError(e.to_string()))?;
                StreamType::TlsUnixStream(acceptor)
            }
            others => others,
        }
    };

    tracing::debug!("[ZMQ CONNECT]: stream: {stream:#?} connected to address: {socket_addr:#?}",);
    get_metrics().add_connections(1); // Update connection metrics

    Ok(ZmqSocket::new(
        stream,
        socket_addr,
        ConnectionType::Accept(listener),
        heartbeat_config,
        reconnection_policy,
    )
    .await)
}

#[cfg(feature = "tls")]
async fn get_tls_acceptor(identity: native_tls::Identity) -> Result<TlsAcceptor, ZmqError> {
    Ok(TlsAcceptor::from(
        native_tls::TlsAcceptor::new(identity).map_err(|e| ZmqError::TlsError(e.to_string()))?,
    ))
}
