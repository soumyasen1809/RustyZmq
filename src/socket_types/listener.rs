use crate::{
    socket_types::{address::SocketAddrType, stream::StreamType},
    zmq_error::ZmqError,
    zmq_socket::ZmqSocket,
};

#[derive(Debug)]
pub enum ListenerType {
    UnixIpcListener(std::os::unix::net::UnixListener),
    TcpListener(std::net::TcpListener),
}

impl ListenerType {
    pub fn zmq_accept(&self) -> Result<ZmqSocket, ZmqError> {
        let (stream, socket_addr) = match self {
            ListenerType::TcpListener(tcp_ln) => {
                log::debug!("[ACCEPT]: listener type - TcpListener");
                let (stream, socket_addr) = tcp_ln
                    .accept()
                    .map_err(|e| ZmqError::AcceptError(e.to_string()))?;
                (
                    StreamType::TcpStream(stream),
                    SocketAddrType::TcpSockAddr(socket_addr),
                )
            }
            ListenerType::UnixIpcListener(unix_ln) => {
                log::debug!("[ACCEPT]: listener type - UnixListener");
                let (stream, socket_addr) = unix_ln
                    .accept()
                    .map_err(|e| ZmqError::AcceptError(e.to_string()))?;
                (
                    StreamType::UnixStream(stream),
                    SocketAddrType::UnixSockAddr(socket_addr),
                )
            }
        };

        Ok(ZmqSocket::new(stream, socket_addr))
    }
}
