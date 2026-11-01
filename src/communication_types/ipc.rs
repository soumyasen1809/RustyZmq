use crate::{
    communication_types::comm_trait::CommunicationTrait,
    socket_types::{address::SocketAddrType, listener::ListenerType, stream::StreamType},
    zmq_error::ZmqError,
    zmq_socket::ZmqSocket,
};
use std::{
    fmt::Debug,
    fs,
    os::unix::net::{SocketAddr, UnixListener, UnixStream},
};

#[derive(Debug)]
pub(crate) struct Ipc {
    sock_address: SocketAddr,
}

impl Ipc {
    pub(crate) fn new(sock_address: String) -> Result<Self, ZmqError> {
        Ok(Self {
            sock_address: SocketAddr::from_pathname(sock_address)
                .map_err(|e| ZmqError::SocketTypeError(e.to_string()))?,
        })
    }
}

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

    fn bind(&self) -> Result<ListenerType, ZmqError> {
        // https://pranitha.dev/posts/rust-ipc-ping-pong/
        let listener = UnixListener::bind_addr(&self.sock_address)
            .map_err(|e| ZmqError::BindError(e.to_string()))?;

        Ok(ListenerType::UnixIpcListener(listener))
    }

    /// Delete the sock file
    fn unbind(&self) -> Result<(), ZmqError> {
        if let Some(path) = SocketAddr::as_pathname(&self.sock_address) {
            fs::remove_file(path).map_err(|e| ZmqError::BindError(e.to_string()))
        } else {
            Err(ZmqError::BindError(
                "No sock file found for IPC to remove".to_string(),
            ))
        }
    }

    fn connect(&self) -> Result<ZmqSocket<Operation>, ZmqError> {
        let stream = UnixStream::connect_addr(&self.sock_address)
            .map_err(|e| ZmqError::BindError(e.to_string()))?;
        let addr =
            SocketAddr::from_pathname(<Self as CommunicationTrait<Operation>>::address(self)?)
                .map_err(|e| ZmqError::ConnectError(e.to_string()))?;

        Ok(ZmqSocket::new(
            StreamType::UnixStream(stream),
            SocketAddrType::UnixSockAddr(addr),
        ))
    }
}
