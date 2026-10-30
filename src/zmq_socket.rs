use crate::socket_type::{SocketAddrType, StreamType};

#[derive(Debug)]
pub struct ZmqSocket {
    stream: StreamType,
    socket_addr: SocketAddrType,
}

impl ZmqSocket {
    pub fn new(stream: StreamType, socket_addr: SocketAddrType) -> Self {
        Self {
            stream,
            socket_addr,
        }
    }

    pub fn stream(&self) -> &StreamType {
        &self.stream
    }

    pub fn socket_addr(&self) -> &SocketAddrType {
        &self.socket_addr
    }
}
