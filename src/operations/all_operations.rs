use crate::{socket_types::stream::StreamType, zmq_error::ZmqError, zmq_socket::ZmqSocket};
use std::io::{Read, Write};

#[derive(Debug)]
pub struct Push;

impl ZmqSocket<Push> {
    pub fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        match &mut self.stream_mut() {
            StreamType::TcpStream(tcp_st) => tcp_st
                .write_all(buf)
                .map_err(|e| ZmqError::SendError(e.to_string())),
            StreamType::UnixStream(unix_st) => unix_st
                .write_all(buf)
                .map_err(|e| ZmqError::SendError(e.to_string())),
        }
    }
}

#[derive(Debug)]
pub struct Pull;

impl ZmqSocket<Pull> {
    pub fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        match &mut self.stream_mut() {
            StreamType::TcpStream(tcp_st) => tcp_st
                .read(&mut buf[..])
                .map_err(|e| ZmqError::ReceiveError(e.to_string())),
            StreamType::UnixStream(unix_st) => unix_st
                .read(&mut buf[..])
                .map_err(|e| ZmqError::ReceiveError(e.to_string())),
        }
    }
}
