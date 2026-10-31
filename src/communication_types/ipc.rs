use crate::{
    communication_types::comm_trait::CommunicationTrait,
    socket_types::{address::SocketAddrType, listener::ListenerType, stream::StreamType},
    zmq_error::ZmqError,
    zmq_socket::ZmqSocket,
};
use std::{
    fmt::Debug,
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

impl CommunicationTrait for Ipc {
    fn address(&self) -> &str {
        if let Some(path) = self.sock_address.as_pathname()
            && let Some(p) = path.to_str()
        {
            p
        } else {
            "No address found for IPC"
        }
    }

    fn bind(&self) -> Result<ListenerType, ZmqError> {
        // https://pranitha.dev/posts/rust-ipc-ping-pong/
        let listener = UnixListener::bind_addr(&self.sock_address)
            .map_err(|e| ZmqError::BindError(e.to_string()))?;

        Ok(ListenerType::UnixIpcListener(listener))
    }

    fn connect(&self) -> Result<ZmqSocket, ZmqError> {
        let stream = UnixStream::connect_addr(&self.sock_address)
            .map_err(|e| ZmqError::BindError(e.to_string()))?;
        let addr = SocketAddr::from_pathname(self.address())
            .map_err(|e| ZmqError::ConnectError(e.to_string()))?;

        Ok(ZmqSocket::new(
            StreamType::UnixStream(stream),
            SocketAddrType::UnixSockAddr(addr),
        ))
    }
}
