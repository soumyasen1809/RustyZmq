use crate::{
    socket_types::{address::SocketAddrType, stream::StreamType},
    zmq_error::ZmqError,
};
use std::io::{Read, Write};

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

    pub fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        match &mut self.stream {
            StreamType::TcpStream(tcp_st) => tcp_st
                .write_all(buf)
                .map_err(|e| ZmqError::SendError(e.to_string())),
            StreamType::UnixStream(unix_st) => unix_st
                .write_all(buf)
                .map_err(|e| ZmqError::SendError(e.to_string())),
        }
    }

    pub fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        match &mut self.stream {
            StreamType::TcpStream(tcp_st) => tcp_st
                .read(&mut buf[..])
                .map_err(|e| ZmqError::ReceiveError(e.to_string())),
            StreamType::UnixStream(unix_st) => unix_st
                .read(&mut buf[..])
                .map_err(|e| ZmqError::ReceiveError(e.to_string())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::diagnostics::init_logging;

    #[test]
    fn send_receive_tcp() -> Result<(), ZmqError> {
        init_logging();

        Ok(())
    }

    #[test]
    fn send_receive_ipc() -> Result<(), ZmqError> {
        init_logging();

        Ok(())
    }
}
