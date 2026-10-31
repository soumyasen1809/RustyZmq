use std::io::{Read, Write};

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
    use crate::{diagnostics::init_logging, zmq_bind::zmq_bind, zmq_connect::zmq_connect};

    const TCP_ADDR: &str = "tcp://127.0.0.1:8080";
    const IPC_ADDR: &str = "ipc:///tmp/unix_stream_test.sock";

    #[test]
    fn send_receive_tcp() -> Result<(), ZmqError> {
        init_logging();

        // Server
        let listener_type = zmq_bind(&TCP_ADDR)?;

        // Client
        let mut zmq_sock_client = zmq_connect(&TCP_ADDR)?;
        log::debug!("[ZMQ SOCKET]: {zmq_sock_client:#?}");
        assert!(TCP_ADDR.contains(&zmq_sock_client.socket_addr().address()?));

        let mut zmq_sock_server = listener_type.zmq_accept()?;
        log::debug!("[ZMQ SOCKET]: {zmq_sock_server:#?}");

        // Server send message
        let send_msg_buf = "Hello";
        zmq_sock_server.zmq_send(send_msg_buf.as_bytes())?;

        // Client receive message
        let mut recv_msg_buf = [0_u8; 1024];
        let bytes_written = zmq_sock_client.zmq_receive(&mut recv_msg_buf)?;
        let msg_buf = String::from_utf8(recv_msg_buf[..bytes_written].to_vec())
            .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
        log::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
        assert_eq!(msg_buf, "Hello");

        Ok(())
    }

    #[test]
    fn send_receive_ipc() -> Result<(), ZmqError> {
        init_logging();

        // Server
        let listener_type = zmq_bind(&IPC_ADDR)?;

        // Client
        let mut zmq_sock_client = zmq_connect(&IPC_ADDR)?;
        log::debug!("[ZMQ SOCKET]: {zmq_sock_client:#?}");
        assert!(IPC_ADDR.contains(&zmq_sock_client.socket_addr().address()?));

        let mut zmq_sock_server = listener_type.zmq_accept()?;
        log::debug!("[ZMQ SOCKET]: {zmq_sock_server:#?}");

        // Server send message
        let send_msg_buf = "Hello";
        zmq_sock_server.zmq_send(send_msg_buf.as_bytes())?;

        // Client receive message
        let mut recv_msg_buf = [0_u8; 1024];
        let bytes_written = zmq_sock_client.zmq_receive(&mut recv_msg_buf)?;
        let msg_buf = String::from_utf8(recv_msg_buf[..bytes_written].to_vec())
            .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
        log::debug!("[ZMQ RECV]: Msg received: {msg_buf:#?}");
        assert_eq!(msg_buf, "Hello");

        Ok(())
    }
}
