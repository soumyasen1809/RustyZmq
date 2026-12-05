use crate::{
    communication_types::comm_trait::CommunicationTrait,
    operations::zmq_message_comm::MessageType,
    socket_types::{
        address::SocketAddrType, listener::ListenerType, reconnection::ReconnectionPolicy,
        socket_heartbeat_config::SocketHeartBeatConfig, socket_timeout::SocketTimeout,
        stream::stream_type::StreamType,
    },
    zmq_error::ZmqError,
};
use std::{marker::PhantomData, sync::Arc, time::Duration};
use tokio::sync::mpsc;

const STREAM_CHANNEL_BUFFER: usize = 10;

#[derive(Debug)]
pub(crate) enum ConnectionType {
    Connect(Box<dyn CommunicationTrait>),
    Accept(Arc<ListenerType>),
}

#[derive(Debug)]
pub struct ZmqSocket<Operation> {
    send_stream_tx: mpsc::Sender<MessageType>,
    recv_stream_rx: mpsc::Receiver<Arc<[u8]>>,
    socket_addr: SocketAddrType,
    socket_timeout: SocketTimeout,
    _operation: PhantomData<Operation>,
}

impl<Operation: Send + Sync> ZmqSocket<Operation> {
    pub(crate) async fn new(
        mut stream: StreamType,
        socket_addr: SocketAddrType,
        connection_type: ConnectionType,
        heartbeat_config: Option<SocketHeartBeatConfig>,
        reconnection_policy: ReconnectionPolicy,
    ) -> Self {
        // | `send_stream_tx` | `ZmqSocket` | Sends outgoing messages into the channel. |
        // | `send_stream_rx` | Connection task | Receives outgoing messages from the channel. |
        let (send_stream_tx, mut send_stream_rx) = mpsc::channel(STREAM_CHANNEL_BUFFER);

        // | `recv_stream_tx` | Connection task | Sends received application messages into the channel. |
        // | `recv_stream_rx` | `ZmqSocket` | Receives messages from the channel. |
        let (recv_stream_tx, recv_stream_rx) = mpsc::channel(STREAM_CHANNEL_BUFFER);

        tokio::spawn(async move {
            let heartbeat_config = heartbeat_config.unwrap_or_default();
            if let Err(e) = stream
                .handle_stream_data(&mut send_stream_rx, &recv_stream_tx, &heartbeat_config)
                .await
                .inspect_err(|e| tracing::error!(%e))
                && matches!(reconnection_policy, ReconnectionPolicy::Once)
            {
                // Reconnection - attempt based on ReconnectionPolicy
                if let ZmqError::HeartBeatRetryFinished(_) = e {
                    match connection_type {
                        ConnectionType::Connect(comm_type) => {
                            if let Ok(conn_params) = comm_type
                                .connect()
                                .await
                                .inspect_err(|e| tracing::error!(%e))
                            {
                                stream = conn_params.params().0;
                                let _ = stream
                                    .handle_stream_data(
                                        &mut send_stream_rx,
                                        &recv_stream_tx,
                                        &heartbeat_config,
                                    )
                                    .await
                                    .inspect_err(|e| tracing::error!(%e));
                            }
                        }
                        ConnectionType::Accept(ln_type) => {
                            if let Ok(conn_params) = ln_type
                                .zmq_accept()
                                .await
                                .inspect_err(|e| tracing::error!(%e))
                            {
                                stream = conn_params.params().0;
                                let _ = stream
                                    .handle_stream_data(
                                        &mut send_stream_rx,
                                        &recv_stream_tx,
                                        &heartbeat_config,
                                    )
                                    .await
                                    .inspect_err(|e| tracing::error!(%e));
                            }
                        }
                    }
                }
            }
        });

        Self {
            send_stream_tx,
            recv_stream_rx,
            socket_addr,
            socket_timeout: SocketTimeout::new(),
            _operation: PhantomData,
        }
    }

    pub fn socket_addr(&self) -> &SocketAddrType {
        &self.socket_addr
    }

    pub fn set_send_timeout(&mut self, timeout: Duration) {
        self.socket_timeout.set_send_timeout(timeout);
    }
    pub fn set_receive_timeout(&mut self, timeout: Duration) {
        self.socket_timeout.set_receive_timeout(timeout);
    }
    pub(crate) fn socket_timeout(&self) -> SocketTimeout {
        self.socket_timeout.clone()
    }

    pub(crate) fn send_stream_tx(&self) -> &mpsc::Sender<MessageType> {
        &self.send_stream_tx
    }
    pub(crate) fn recv_stream_rx(&mut self) -> &mut mpsc::Receiver<Arc<[u8]>> {
        &mut self.recv_stream_rx
    }
}

#[cfg(test)]
mod tests {

    use crate::{
        diagnostics::logging,
        operations::{
            point_send_receive::{ZmqPointReceiverSocket, ZmqPointSenderSocket},
            zmq_operations::{PointReceive, PointSend},
        },
        test_utils::{get_tcp_listener_with_local_address, get_temp_path},
        zmq_accept::zmq_accept,
        zmq_bind::zmq_bind,
        zmq_connect::zmq_connect,
        zmq_error::ZmqError,
        zmq_socket::ReconnectionPolicy,
    };
    #[cfg(feature = "tls")]
    use rcgen::{Certificate, CertificateParams, KeyPair, PKCS_RSA_SHA256};
    #[cfg(feature = "tls")]
    use time::{Duration, OffsetDateTime};
    #[cfg(feature = "tls")]
    use tokio_native_tls::native_tls;

    #[cfg(feature = "tls")]
    const FAKE_TLS_DOMAIN: &str = "localhost";

    #[cfg(feature = "tls")]
    fn get_test_certificate() -> Result<(Certificate, KeyPair), ZmqError> {
        let mut params = CertificateParams::new(vec![FAKE_TLS_DOMAIN.to_string()])
            .map_err(|e| ZmqError::TlsError(e.to_string()))?;

        let day = Duration::new(86400, 0);
        params.not_before = OffsetDateTime::now_utc()
            .checked_sub(day)
            .ok_or(ZmqError::TlsError("Can not sub time".to_string()))?;
        params.not_after = OffsetDateTime::now_utc()
            .checked_add(day)
            .ok_or(ZmqError::TlsError("Can not add time".to_string()))?;

        let signing_key = KeyPair::generate_for(&PKCS_RSA_SHA256)
            .map_err(|e| ZmqError::TlsError(e.to_string()))?;
        let cert = params
            .self_signed(&signing_key)
            .map_err(|e| ZmqError::TlsError(e.to_string()))?;
        Ok((cert, signing_key))
    }

    #[cfg(feature = "tls")]
    pub(crate) fn get_fake_identity() -> Result<native_tls::Identity, ZmqError> {
        let (cert, signing_key) = get_test_certificate()?;
        native_tls::Identity::from_pkcs8(
            cert.pem().as_bytes(),
            signing_key.serialize_pem().as_bytes(),
        )
        .map_err(|e| ZmqError::TlsError(e.to_string()))
    }

    #[tokio::test]
    async fn point_send_receive_tcp() -> Result<(), ZmqError> {
        logging::init_logging();

        let (listener, addr) = get_tcp_listener_with_local_address().await?;
        let client_sock_fut = zmq_connect::<PointReceive>(
            &addr,
            None,
            ReconnectionPolicy::None,
            #[cfg(feature = "tls")]
            FAKE_TLS_DOMAIN,
            #[cfg(feature = "tls")]
            true,
        );

        let server_sock_fut = zmq_accept::<PointSend>(
            listener,
            None,
            ReconnectionPolicy::None,
            #[cfg(feature = "tls")]
            get_fake_identity()?,
        );

        let (client_sock, server_sock) = tokio::try_join!(client_sock_fut, server_sock_fut)?;

        tracing::debug!("Client Socket: {client_sock:#?}");
        assert!(addr.contains(&client_sock.socket_addr().address()?));
        let mut point_client_sock = ZmqPointReceiverSocket::new(client_sock);

        tracing::debug!("Server Socket: {server_sock:#?}");
        let mut point_server_sock = ZmqPointSenderSocket::new(server_sock);
        let request = "Hola";
        point_server_sock.zmq_send(request.as_bytes()).await?;

        let mut buf = [0_u8; 1024];
        let bytes_written = point_client_sock.zmq_receive(&mut buf).await?;
        let response = buf[..bytes_written].to_vec();
        tracing::debug!("Received buffer: {:#?}", response);
        assert_eq!(response, request.as_bytes());

        Ok(())
    }

    #[tokio::test]
    async fn point_send_receive_ipc() -> Result<(), ZmqError> {
        logging::init_logging();

        let (_temp_dir, temp_path) = get_temp_path()?;

        let listener = zmq_bind(&temp_path).await?;
        tracing::debug!("Listener: {listener:#?}");

        let client_sock_fut = zmq_connect::<PointReceive>(
            &temp_path,
            None,
            ReconnectionPolicy::None,
            #[cfg(feature = "tls")]
            FAKE_TLS_DOMAIN,
            #[cfg(feature = "tls")]
            true,
        );

        let server_sock_fut = zmq_accept::<PointSend>(
            listener,
            None,
            ReconnectionPolicy::None,
            #[cfg(feature = "tls")]
            get_fake_identity()?,
        );

        let (client_sock, server_sock) = tokio::try_join!(client_sock_fut, server_sock_fut)?;

        tracing::debug!("Client Socket: {client_sock:#?}");
        assert!(temp_path.contains(&client_sock.socket_addr().address()?));
        let mut point_client_sock = ZmqPointReceiverSocket::new(client_sock);

        tracing::debug!("Server Socket: {server_sock:#?}");
        let mut point_server_sock = ZmqPointSenderSocket::new(server_sock);
        let request = "Hola";
        point_server_sock.zmq_send(request.as_bytes()).await?;

        let mut buf = [0_u8; 1024];
        let bytes_written = point_client_sock.zmq_receive(&mut buf).await?;
        let response = buf[..bytes_written].to_vec();
        tracing::debug!("Received buffer: {:#?}", response);
        assert_eq!(response, request.as_bytes());

        Ok(())
    }
}
