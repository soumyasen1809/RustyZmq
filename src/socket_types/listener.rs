#[cfg(feature = "fake_comm")]
use crate::communication_types::fake_comm::fake_registry;
use crate::{
    socket_types::{
        address::SocketAddrType, connect_params::ZmqConnectParams, stream::stream_type::StreamType,
    },
    zmq_error::ZmqError,
};
#[cfg(feature = "fake_comm")]
use tokio::io::DuplexStream;
use tokio::net::unix::SocketAddr;
use tokio_util::sync::CancellationToken;

#[derive(Debug)]
pub enum ListenerType {
    UnixIpcListener {
        listener: tokio::sync::Mutex<Option<tokio::net::UnixListener>>,
        cancel_token: CancellationToken,
    },
    TcpListener {
        listener: tokio::sync::Mutex<Option<tokio::net::TcpListener>>,
        cancel_token: CancellationToken,
    },
    #[cfg(feature = "fake_comm")]
    FakeCommListener {
        listener: tokio::sync::Mutex<Option<tokio::sync::mpsc::Receiver<DuplexStream>>>,
        cancel_token: CancellationToken,
        address: String,
    },
}

impl ListenerType {
    pub async fn zmq_accept(&self) -> Result<ZmqConnectParams, ZmqError> {
        let listener_accept_result = match self {
            ListenerType::TcpListener {
                listener: tcp_ln,
                cancel_token,
            } => {
                tracing::debug!("[ACCEPT]: listener type - TcpListener");

                let mut guard = tcp_ln.lock().await;
                let listener = guard
                    .as_mut()
                    .ok_or(ZmqError::AcceptError("Listener not found".to_string()))?;

                tokio::select! {
                    _ = cancel_token.cancelled() => {
                        tracing::warn!("Received cancellation token");
                        Err(ZmqError::AcceptError("Connection cancelled".to_string()))
                    },
                    sock_result = listener.accept() => {
                        let (stream, socket_addr) = sock_result.map_err(|e| ZmqError::AcceptError(e.to_string()))?;
                        Ok((
                            StreamType::TcpStream(stream),
                            SocketAddrType::TcpSockAddr(socket_addr),
                        ))
                    },
                }
            }
            ListenerType::UnixIpcListener {
                listener: unix_ln,
                cancel_token,
            } => {
                tracing::debug!("[ACCEPT]: listener type - UnixListener");

                let mut guard = unix_ln.lock().await;
                let listener = guard
                    .as_mut()
                    .ok_or(ZmqError::AcceptError("Listener not found".to_string()))?;

                tokio::select! {
                    _ = cancel_token.cancelled() => {
                        tracing::warn!("Received cancellation token");
                        Err(ZmqError::AcceptError("Connection cancelled".to_string()))
                    },
                    sock_result = listener.accept() => {
                        let (stream, socket_addr) = sock_result.map_err(|e| ZmqError::AcceptError(e.to_string()))?;
                        Ok((
                            StreamType::UnixStream(stream),
                            SocketAddrType::UnixSockAddr(std::os::unix::net::SocketAddr::from(socket_addr)),
                        ))
                    },
                }
            }
            #[cfg(feature = "fake_comm")]
            ListenerType::FakeCommListener {
                listener: fake_ln,
                cancel_token,
                address,
            } => {
                let mut guard = fake_ln.lock().await;
                let listener = guard
                    .as_mut()
                    .ok_or(ZmqError::AcceptError("Listener not found".to_string()))?;

                tokio::select! {
                    _ = cancel_token.cancelled() => {
                        tracing::warn!("Received cancellation token");
                        Err(ZmqError::AcceptError("Connection cancelled".to_string()))
                    },
                    sock_result = listener.recv() => {
                        let stream = sock_result.ok_or(ZmqError::AcceptError("Fake stream not received".to_string()))?;
                        Ok((
                            StreamType::FakeCommStream(stream),
                            SocketAddrType::FakeCommAddr(address.to_string()),
                        ))
                    },
                }
            }
        };

        let (stream, socket_addr) = listener_accept_result?;
        Ok(ZmqConnectParams::new(stream, socket_addr))
    }

    pub async fn local_addr(&self) -> Result<String, ZmqError> {
        match self {
            ListenerType::TcpListener {
                listener: tcp_ln,
                cancel_token: _,
            } => {
                let mut guard = tcp_ln.lock().await;
                let listener = guard
                    .as_mut()
                    .ok_or(ZmqError::AcceptError("Listener not found".to_string()))?;
                let addr = listener
                    .local_addr()
                    .map_err(|e| ZmqError::SocketTypeError(e.to_string()))?;
                Ok(addr.to_string())
            }
            ListenerType::UnixIpcListener { .. } => {
                tracing::error!("Local Address not possible for UnixIpcListener");
                Err(ZmqError::SocketTypeError(
                    "Local Address not possible for UnixIpcListener".to_string(),
                ))
            }
            #[cfg(feature = "fake_comm")]
            ListenerType::FakeCommListener { address, .. } => Ok(address.clone()),
        }
    }

    pub(crate) async fn unbind(&self) -> Result<(), ZmqError> {
        match self {
            ListenerType::TcpListener { listener, .. } => {
                let mut guard = listener.lock().await;
                let ln = guard
                    .take()
                    .ok_or(ZmqError::AcceptError("Listener not found".to_string()))?;
                drop(ln);

                Ok(())
            }
            ListenerType::UnixIpcListener { listener, .. } => {
                let mut guard = listener.lock().await;
                let ln = guard
                    .take()
                    .ok_or(ZmqError::AcceptError("Listener not found".to_string()))?;

                let sock_address = ln
                    .local_addr()
                    .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
                drop(ln);

                if let Some(path) = SocketAddr::as_pathname(&sock_address) {
                    tokio::fs::remove_file(path)
                        .await
                        .map_err(|e| ZmqError::BindError(e.to_string()))?;
                    Ok(())
                } else {
                    Err(ZmqError::BindError(
                        "No sock file found for IPC to remove".to_string(),
                    ))
                }
            }
            #[cfg(feature = "fake_comm")]
            ListenerType::FakeCommListener {
                listener, address, ..
            } => {
                let mut guard = listener.lock().await;
                let ln = guard
                    .take()
                    .ok_or(ZmqError::AcceptError("Listener not found".to_string()))?;
                drop(ln);

                {
                    let mut guard = fake_registry().lock().await;
                    guard.remove(address);
                }

                Ok(())
            }
        }
    }

    pub(crate) fn cancel_token(&self) -> &CancellationToken {
        match self {
            Self::TcpListener { cancel_token, .. } | Self::UnixIpcListener { cancel_token, .. } => {
                cancel_token
            }
            #[cfg(feature = "fake_comm")]
            Self::FakeCommListener { cancel_token, .. } => cancel_token,
        }
    }
}
