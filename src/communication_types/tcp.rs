use crate::{
    communication_types::comm_trait::CommunicationTrait,
    errors::ZmqError,
    socket_type::{ListenerType, StreamType},
};
use std::{
    fmt::Debug,
    net::{TcpListener, TcpStream},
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

impl CommunicationTrait for Tcp {
    fn address(&self) -> &str {
        &self.address
    }

    fn bind(&self) -> Result<ListenerType, ZmqError> {
        let listener =
            TcpListener::bind(&self.address).map_err(|e| ZmqError::BindError(e.to_string()))?;
        Ok(ListenerType::TcpListener(listener))
    }

    fn connect(&self) -> Result<StreamType, ZmqError> {
        let stream =
            TcpStream::connect(&self.address).map_err(|e| ZmqError::ConnectError(e.to_string()))?;
        Ok(StreamType::TcpStream(stream))
    }
}
