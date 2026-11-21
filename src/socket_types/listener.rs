use crate::{
    socket_types::{
        address::SocketAddrType, socket_heartbeat_config::SocketHeartBeatConfig, stream::StreamType,
    },
    zmq_error::ZmqError,
    zmq_socket::ZmqSocket,
};
use tokio::net::unix::SocketAddr;

#[derive(Debug)]
pub enum ListenerType {
    UnixIpcListener(tokio::net::UnixListener),
    TcpListener(tokio::net::TcpListener),
}

impl ListenerType {
    pub async fn zmq_accept<Operation: Send + Sync>(
        &self,
        heartbeat_config: Option<SocketHeartBeatConfig>,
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

        Ok(ZmqSocket::new(stream, socket_addr, heartbeat_config).await)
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

    pub(crate) async fn unbind(self) -> Result<(), ZmqError> {
        match self {
            ListenerType::TcpListener(tcp_ln) => {
                drop(tcp_ln);
                Ok(())
            }
            ListenerType::UnixIpcListener(ipc_ln) => {
                let sock_address = ipc_ln
                    .local_addr()
                    .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
                if let Some(path) = SocketAddr::as_pathname(&sock_address) {
                    tokio::fs::remove_file(path)
                        .await
                        .map_err(|e| ZmqError::BindError(e.to_string()))?;
                    drop(ipc_ln);
                    Ok(())
                } else {
                    Err(ZmqError::BindError(
                        "No sock file found for IPC to remove".to_string(),
                    ))
                }
            }
        }
    }
}
