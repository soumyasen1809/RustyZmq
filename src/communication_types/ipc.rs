use crate::{
    communication_types::comm_trait::CommunicationTrait,
    socket_types::{address::SocketAddrType, listener::ListenerType, stream::StreamType},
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
            sock_address: tokio_sock_addr(sock_address)?,
        })
    }
}

#[async_trait::async_trait]
impl<Operation> CommunicationTrait<Operation> for Ipc {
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

    /// Delete the sock file
    async fn unbind(&self) -> Result<(), ZmqError> {
        if let Some(path) = SocketAddr::as_pathname(&self.sock_address) {
            tokio::fs::remove_file(path)
                .await
                .map_err(|e| ZmqError::BindError(e.to_string()))
        } else {
            Err(ZmqError::BindError(
                "No sock file found for IPC to remove".to_string(),
            ))
        }
    }

    async fn connect(&self) -> Result<ZmqSocket<Operation>, ZmqError> {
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
        ))
    }
}

fn tokio_sock_addr(sock_address: String) -> Result<tokio::net::unix::SocketAddr, ZmqError> {
    Ok(tokio::net::unix::SocketAddr::from(
        std::os::unix::net::SocketAddr::from_pathname(sock_address)
            .map_err(|e| ZmqError::SocketTypeError(e.to_string()))?,
    ))
}
