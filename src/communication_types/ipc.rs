use crate::{
    communication_types::comm_trait::CommunicationTrait,
    socket_types::{
        address::SocketAddrType, connect_params::ZmqConnectParams, listener::ListenerType,
        stream::stream_type::StreamType,
    },
    zmq_error::ZmqError,
};
use std::fmt::Debug;
use tokio::{
    net::{UnixListener, UnixStream, unix::SocketAddr},
    sync::Mutex,
};
use tokio_util::sync::CancellationToken;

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
impl CommunicationTrait for Ipc {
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

        let cancel_token = CancellationToken::new();

        Ok(ListenerType::UnixIpcListener {
            listener: Mutex::new(Some(listener)),
            cancel_token,
        })
    }

    async fn connect(&self) -> Result<ZmqConnectParams, ZmqError> {
        let stream = UnixStream::connect_addr(&self.sock_address)
            .await
            .map_err(|e| ZmqError::BindError(e.to_string()))?;
        let addr = std::os::unix::net::SocketAddr::from_pathname(Self::address(self)?)
            .map_err(|e| ZmqError::ConnectError(e.to_string()))?;

        Ok(ZmqConnectParams::new(
            StreamType::UnixStream(stream),
            SocketAddrType::UnixSockAddr(addr),
        ))
    }
}
