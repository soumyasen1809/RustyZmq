use std::io::Write;

use crate::{
    socket_types::{address::SocketAddrType, stream::StreamType},
    zmq_error::ZmqError,
};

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

    pub fn zmq_send(&mut self, data: &[u8]) -> Result<(), ZmqError> {
        match &mut self.stream {
            StreamType::TcpStream(tcp_st) => tcp_st
                .write_all(data)
                .map_err(|e| ZmqError::SendError(e.to_string())),
            StreamType::UnixStream(unix_st) => unix_st
                .write_all(data)
                .map_err(|e| ZmqError::SendError(e.to_string())),
        }
    }
}
