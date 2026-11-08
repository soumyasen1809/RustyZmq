use crate::{
    socket_types::{address::SocketAddrType, stream::StreamType},
    zmq_error::ZmqError,
    zmq_socket::ZmqSocket,
};

#[derive(Debug)]
pub enum ListenerType {
    UnixIpcListener(tokio::net::UnixListener),
    TcpListener(tokio::net::TcpListener),
}

impl ListenerType {
    pub async fn zmq_accept<Operation: Send + Sync>(
        &self,
    ) -> Result<ZmqSocket<Operation>, ZmqError> {
        let (stream, socket_addr) = match self {
            ListenerType::TcpListener(tcp_ln) => {
                tracing::debug!("[ACCEPT]: listener type - TcpListener");
                let (stream, socket_addr) = tcp_ln
                    .accept()
                    .await
                    .map_err(|e| ZmqError::AcceptError(e.to_string()))?;
                (
                    StreamType::TcpStream(stream),
                    SocketAddrType::TcpSockAddr(socket_addr),
                )
            }
            ListenerType::UnixIpcListener(unix_ln) => {
                tracing::debug!("[ACCEPT]: listener type - UnixListener");
                let (stream, socket_addr) = unix_ln
                    .accept()
                    .await
                    .map_err(|e| ZmqError::AcceptError(e.to_string()))?;
                (
                    StreamType::UnixStream(stream),
                    SocketAddrType::UnixSockAddr(std::os::unix::net::SocketAddr::from(socket_addr)),
                )
            }
        };

        Ok(ZmqSocket::new(stream, socket_addr))
    }

    pub fn local_addr(&self) -> Result<String, ZmqError> {
        match self {
            ListenerType::TcpListener(tcp_ln) => {
                let addr = tcp_ln
                    .local_addr()
                    .map_err(|e| ZmqError::SocketTypeError(e.to_string()))?;
                Ok(addr.to_string())
            }
            ListenerType::UnixIpcListener(_) => {
                tracing::error!("Local Address not possible for UnixIpcListener");
                Err(ZmqError::SocketTypeError(
                    "Local Address not possible for UnixIpcListener".to_string(),
                ))
            }
        }
    }
}
