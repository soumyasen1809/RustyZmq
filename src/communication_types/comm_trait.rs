use crate::{
    socket_types::{
        address::SocketAddrType, listener::ListenerType, stream::stream_type::StreamType,
    },
    zmq_error::ZmqError,
};
use std::fmt::Debug;

#[derive(Debug)]
pub struct ZmqConnectParams {
    stream: StreamType,
    socket_addr: SocketAddrType,
}

impl ZmqConnectParams {
    pub(crate) fn new(stream: StreamType, socket_addr: SocketAddrType) -> Self {
        Self {
            stream,
            socket_addr,
        }
    }

    pub(crate) fn params(self) -> (StreamType, SocketAddrType) {
        (self.stream, self.socket_addr)
    }
}

#[async_trait::async_trait]
pub(crate) trait CommunicationTrait: Send + Sync {
    fn address(&self) -> Result<&str, ZmqError>;
    async fn bind(&self) -> Result<ListenerType, ZmqError>;
    async fn connect(&self) -> Result<ZmqConnectParams, ZmqError>;
}

impl Debug for dyn CommunicationTrait {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:#?}", self.address())
    }
}
