use crate::{
    communication_types::comm_trait::CommunicationTrait,
    socket_types::{address::SocketAddrType, listener::ListenerType, stream::StreamType},
    zmq_error::ZmqError,
    zmq_socket::ZmqSocket,
};
use std::{
    fmt::Debug,
    net::{SocketAddr, TcpListener, TcpStream},
    str::FromStr,
};

#[derive(Debug)]
pub(crate) struct Tcp {
    address: String,
}

impl Tcp {
    pub(crate) fn new(address: String) -> Self {
        Self { address }
    }
}

impl<Operation> CommunicationTrait<Operation> for Tcp {
    fn address(&self) -> Result<&str, ZmqError> {
        Ok(&self.address)
    }

    fn bind(&self) -> Result<ListenerType, ZmqError> {
        let listener =
            TcpListener::bind(&self.address).map_err(|e| ZmqError::BindError(e.to_string()))?;

        Ok(ListenerType::TcpListener(listener))
    }

    /// Nothing to cleanup for TCP
    fn unbind(&self) -> Result<(), ZmqError> {
        Ok(())
    }

    fn connect(&self) -> Result<ZmqSocket<Operation>, ZmqError> {
        let stream =
            TcpStream::connect(&self.address).map_err(|e| ZmqError::ConnectError(e.to_string()))?;
        let addr = SocketAddr::from_str(<Self as CommunicationTrait<Operation>>::address(self)?)
            .map_err(|e| ZmqError::ConnectError(e.to_string()))?;

        Ok(ZmqSocket::new(
            StreamType::TcpStream(stream),
            SocketAddrType::TcpSockAddr(addr),
        ))
    }
}
