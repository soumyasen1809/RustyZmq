use crate::{
    communication_types::comm_trait::CommunicationTrait,
    socket_types::{
        address::SocketAddrType, listener::ListenerType,
        socket_heartbeat_config::SocketHeartBeatConfig, stream::StreamType,
    },
    zmq_error::ZmqError,
    zmq_socket::ZmqSocket,
};
use std::fmt::Debug;
use tokio::net::{UnixListener, UnixStream, unix::SocketAddr};

#[derive(Debug)]
pub(crate) struct Ipc {
    sock_address: SocketAddr,
}

impl Ipc {
    pub(crate) fn new(sock_address: String) -> Result<Self, ZmqError> {
        Ok(Self {
            sock_address: tokio::net::unix::SocketAddr::from(
                std::os::unix::net::SocketAddr::from_pathname(sock_address)
                    .map_err(|e| ZmqError::SocketTypeError(e.to_string()))?,
            ),
        })
    }
}

#[async_trait::async_trait]
impl<Operation: Send + Sync> CommunicationTrait<Operation> for Ipc {
    fn address(&self) -> Result<&str, ZmqError> {
        if let Some(path) = self.sock_address.as_pathname()
            && let Some(p) = path.to_str()
        {
            Ok(p)
        } else {
            Err(ZmqError::BindError("No address found for IPC".to_string()))
        }
    }

    async fn bind(&self) -> Result<ListenerType, ZmqError> {
        // https://pranitha.dev/posts/rust-ipc-ping-pong/
        let listener = UnixListener::bind_addr(&self.sock_address)
            .map_err(|e| ZmqError::BindError(e.to_string()))?;

        Ok(ListenerType::UnixIpcListener(listener))
    }

    async fn connect(
        &self,
        heartbeat_config: Option<SocketHeartBeatConfig>,
    ) -> Result<ZmqSocket<Operation>, ZmqError> {
        let stream = UnixStream::connect_addr(&self.sock_address)
            .await
            .map_err(|e| ZmqError::BindError(e.to_string()))?;
        let addr = std::os::unix::net::SocketAddr::from_pathname(<Self as CommunicationTrait<
            Operation,
        >>::address(self)?)
        .map_err(|e| ZmqError::ConnectError(e.to_string()))?;

        Ok(ZmqSocket::new(
            StreamType::UnixStream(stream),
            SocketAddrType::UnixSockAddr(addr),
            heartbeat_config,
        )
        .await)
    }
}
