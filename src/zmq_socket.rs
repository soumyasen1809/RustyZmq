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
    use crate::{
        diagnostics::init_logging,
        test_utils::{get_tcp_listener_with_local_address, get_temp_path},
        zmq_bind::zmq_bind,
        zmq_connect::zmq_connect,
    };

    #[test]
    fn send_receive_tcp() -> Result<(), ZmqError> {
        init_logging();

        let (listener, addr) = get_tcp_listener_with_local_address()?;
        let mut client_sock = zmq_connect(&addr)?;
        log::debug!("Client Socket: {client_sock:#?}");
        assert!(addr.contains(&client_sock.socket_addr().address()?));

        let mut server_sock = listener.zmq_accept()?;
        log::debug!("Server Socket: {server_sock:#?}");
        let request = b"Ping";
        server_sock.zmq_send(b"Ping")?;

        let mut buf = [0_u8; 1024];
        let bytes_written = client_sock.zmq_receive(&mut buf)?;
        let response = buf[..bytes_written].to_vec();
        log::debug!("Received buffer: {:#?}", response);
        assert_eq!(response, request);

        Ok(())
    }

    #[test]
    fn send_receive_ipc() -> Result<(), ZmqError> {
        init_logging();

        let (_temp_dir, temp_path) = get_temp_path()?;

        let listener = zmq_bind(&temp_path)?;
        log::debug!("Listener: {listener:#?}");

        let mut client_sock = zmq_connect(&temp_path)?;
        log::debug!("Client Socket: {client_sock:#?}");
        assert!(temp_path.contains(&client_sock.socket_addr().address()?));

        let mut server_sock = listener.zmq_accept()?;
        log::debug!("Server Socket: {server_sock:#?}");
        let request = b"Ping";
        server_sock.zmq_send(b"Ping")?;

        let mut buf = [0_u8; 1024];
        let bytes_written = client_sock.zmq_receive(&mut buf)?;
        let response = buf[..bytes_written].to_vec();
        log::debug!("Received buffer: {:#?}", response);
        assert_eq!(response, request);

        Ok(())
    }
}
