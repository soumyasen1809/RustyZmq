use crate::socket_types::{address::SocketAddrType, stream::stream_type::StreamType};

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
