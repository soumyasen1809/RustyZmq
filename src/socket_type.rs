use crate::{errors::ZmqError, zmq_socket::ZmqSocket};

#[derive(Debug)]
pub enum ListenerType {
    UnixIpcListener(std::os::unix::net::UnixListener),
    TcpListener(std::net::TcpListener),
}

#[derive(Debug)]
pub enum StreamType {
    UnixStream(std::os::unix::net::UnixStream),
    TcpStream(std::net::TcpStream),
}

#[derive(Debug)]
pub enum SocketAddrType {
    UnixSockAddr(std::os::unix::net::SocketAddr),
    TcpSockAddr(std::net::SocketAddr),
}

impl ListenerType {
    pub fn accept(&self) -> Result<ZmqSocket, ZmqError> {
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

impl SocketAddrType {
    pub fn address(&self) -> Result<String, ZmqError> {
        match self {
            Self::TcpSockAddr(tcp_ad) => Ok(tcp_ad.to_string()),
            Self::UnixSockAddr(unix_ad) => {
                let path = unix_ad.as_pathname();
                let path = path.ok_or(ZmqError::SocketTypeError(
                    "Socket Address not found".to_string(),
                ))?;
                let path = path.to_str().ok_or(ZmqError::ConversionError(
                    "Unable to convert Path to string".to_string(),
                ))?;
                Ok(path.to_string())
            }
        }
    }
}
