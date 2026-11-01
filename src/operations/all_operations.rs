use crate::{socket_types::stream::StreamType, zmq_error::ZmqError, zmq_socket::ZmqSocket};
use std::io::{Read, Write};

#[derive(Debug)]
pub struct PointSend;

#[derive(Debug)]
pub struct PointReceive;

#[derive(Debug)]
pub struct Push;

#[derive(Debug)]
pub struct Pull;

#[derive(Debug)]
pub struct Pub;

#[derive(Debug)]
pub struct Sub;

impl ZmqSocket<PointSend> {
    pub(crate) fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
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

impl ZmqSocket<PointReceive> {
    pub(crate) fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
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

impl ZmqSocket<Push> {
    pub(crate) fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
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

impl ZmqSocket<Pull> {
    pub(crate) fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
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

impl ZmqSocket<Pub> {
    pub(crate) fn zmq_publish(&mut self) -> Result<(), ZmqError> {
        Ok(())
    }
}

impl ZmqSocket<Sub> {
    pub(crate) fn zmq_subscribe(&mut self) -> Result<(), ZmqError> {
        Ok(())
    }
}
