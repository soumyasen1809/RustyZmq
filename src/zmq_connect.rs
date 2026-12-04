#[cfg(feature = "tls")]
use crate::socket_types::stream::stream_type::StreamType;
use crate::{
    diagnostics::metrics::get_metrics,
    parse::parse_address,
    socket_types::{
        reconnection::ReconnectionPolicy, socket_heartbeat_config::SocketHeartBeatConfig,
    },
    zmq_error::ZmqError,
    zmq_socket::{ConnectionType, ZmqSocket},
};
#[cfg(feature = "tls")]
use tokio_native_tls::{
    TlsConnector,
    native_tls::{self},
};

pub async fn zmq_connect<Operation>(
    address: &impl AsRef<str>,
    heartbeat_config: Option<SocketHeartBeatConfig>,
    reconnection_policy: ReconnectionPolicy,
    #[cfg(feature = "tls")] tls_domain: &str,
) -> Result<ZmqSocket<Operation>, ZmqError>
where
    Operation: std::fmt::Debug + Send + Sync,
{
    let comm_typ = parse_address(address)?;
    let zmq_connect_params = comm_typ.connect().await?;
    let (stream, socket_addr) = zmq_connect_params.params();

    #[cfg(feature = "tls")]
    let stream = {
        match stream {
            StreamType::TcpStream(tcp) => {
                let tls_connector = get_tls_connector().await?;
                let connector = tls_connector
                    .connect(tls_domain, tcp)
                    .await
                    .map_err(|e| ZmqError::TlsError(e.to_string()))?;
                StreamType::TlsTcpStream(connector)
            }
            StreamType::UnixStream(unix) => {
                let tls_connector = get_tls_connector().await?;
                let connector = tls_connector
                    .connect(tls_domain, unix)
                    .await
                    .map_err(|e| ZmqError::TlsError(e.to_string()))?;
                StreamType::TlsUnixStream(connector)
            }
            others => others,
        }
    };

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

#[cfg(feature = "tls")]
async fn get_tls_connector() -> Result<TlsConnector, ZmqError> {
    Ok(TlsConnector::from(
        native_tls::TlsConnector::builder()
            .danger_accept_invalid_certs(true)
            .build()
            .map_err(|e| ZmqError::TlsError(e.to_string()))?,
    ))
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

    #[cfg(feature = "tls")]
    const FAKE_TLS_DOMAIN: &str = "localhost";

    #[cfg(feature = "tls")]
    const TEST_IDENTITY: &[u8] = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/certs/test-identity.p12"
    ));
    #[cfg(feature = "tls")]
    const TEST_PASS: &str = "test-password";

    #[cfg(feature = "tls")]
    pub(crate) fn get_fake_identity() -> Result<native_tls::Identity, ZmqError> {
        native_tls::Identity::from_pkcs12(TEST_IDENTITY, TEST_PASS)
            .map_err(|e| ZmqError::TlsError(e.to_string()))
    }

    #[tokio::test]
    async fn connect_tcp_address() -> Result<(), ZmqError> {
        logging::init_logging();

        let (listener, addr) = get_tcp_listener_with_local_address().await?;
        let client_sock_fut = zmq_connect::<Pull>(
            &addr,
            None,
            ReconnectionPolicy::None,
            #[cfg(feature = "tls")]
            FAKE_TLS_DOMAIN,
        );

        let server_sock_fut = zmq_accept::<Push>(
            Arc::clone(&listener),
            None,
            ReconnectionPolicy::None,
            #[cfg(feature = "tls")]
            get_fake_identity()?,
        );

        let (client_sock, server_sock) = tokio::try_join!(client_sock_fut, server_sock_fut)?;

        tracing::debug!("Client Socket: {client_sock:#?}");
        assert!(addr.contains(&client_sock.socket_addr().address()?));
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

        let client_sock_fut = zmq_connect::<Pull>(
            &temp_path,
            None,
            ReconnectionPolicy::None,
            #[cfg(feature = "tls")]
            FAKE_TLS_DOMAIN,
        );

        let server_sock_fut = zmq_accept::<Push>(
            Arc::clone(&listener),
            None,
            ReconnectionPolicy::None,
            #[cfg(feature = "tls")]
            get_fake_identity()?,
        );

        let (client_sock, server_sock) = tokio::try_join!(client_sock_fut, server_sock_fut)?;

        tracing::debug!("Client Socket: {client_sock:#?}");
        assert!(temp_path.contains(&client_sock.socket_addr().address()?));
        tracing::debug!("Server Socket: {server_sock:#?}");

        zmq_unbind(listener).await?;

        Ok(())
    }

    #[tokio::test]
    #[cfg(feature = "fake_comm")]
    async fn connect_fake_tcp_address() -> Result<(), ZmqError> {
        logging::init_logging();

        let (listener, addr) = get_fake_listener_with_address().await?;
        let client_sock_fut = zmq_connect::<Pull>(
            &addr,
            None,
            ReconnectionPolicy::None,
            #[cfg(feature = "tls")]
            FAKE_TLS_DOMAIN,
        );

        let server_sock_fut = zmq_accept::<Push>(
            Arc::clone(&listener),
            None,
            ReconnectionPolicy::None,
            #[cfg(feature = "tls")]
            get_fake_identity()?,
        );

        let (client_sock, server_sock) = tokio::try_join!(client_sock_fut, server_sock_fut)?;

        tracing::debug!("Client Socket: {client_sock:#?}");
        assert!(addr.contains(&client_sock.socket_addr().address()?));
        tracing::debug!("Server Socket: {server_sock:#?}");

        zmq_unbind(listener).await?;

        Ok(())
    }
}
