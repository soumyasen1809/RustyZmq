use crate::errors::ZmqError;
use std::{
    fmt::Debug,
    fs::remove_file,
    net::TcpListener,
    os::unix::net::{SocketAddr, UnixListener},
};

pub(crate) trait CommunicationTrait {
    fn address(&self) -> &str;
    fn bind(&self) -> Result<ListenerType, ZmqError>;
}

impl Debug for dyn CommunicationTrait {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:#?}", self.address())
    }
}

#[derive(Debug)]
pub(crate) enum ListenerType {
    UnixIpcListener(UnixListener),
    TcpListener(TcpListener),
}

#[derive(Debug)]
pub(crate) struct Ipc {
    sock_address: SocketAddr,
}

impl Ipc {
    pub(crate) fn new(sock_address: String) -> Result<Self, ZmqError> {
        Ok(Self {
            sock_address: SocketAddr::from_pathname(sock_address)
                .map_err(|e| ZmqError::SocketTypeError(e.to_string()))?,
        })
    }
}

impl Drop for Ipc {
    fn drop(&mut self) {
        // Clear the sock file that was created
        if let Some(sock_file_path) = self.sock_address.as_pathname()
            && let Some(p) = sock_file_path.to_str()
        {
            if let Err(e) = remove_file(p) {
                log::error!("Unable to remove sock file at {p:#?}; reason: {e:#?}");
            }
        }
    }
}

impl CommunicationTrait for Ipc {
    fn address(&self) -> &str {
        if let Some(path) = self.sock_address.as_pathname()
            && let Some(p) = path.to_str()
        {
            p
        } else {
            "No address found for IPC"
        }
    }

    fn bind(&self) -> Result<ListenerType, ZmqError> {
        // https://pranitha.dev/posts/rust-ipc-ping-pong/
        let listener = UnixListener::bind_addr(&self.sock_address)
            .map_err(|e| ZmqError::BindError(e.to_string()))?;
        Ok(ListenerType::UnixIpcListener(listener))
    }
}

#[derive(Debug)]
pub(crate) struct Tcp {
    address: String,
}

impl Tcp {
    pub(crate) fn new(address: String) -> Self {
        Self { address }
    }
}

impl CommunicationTrait for Tcp {
    fn address(&self) -> &str {
        &self.address
    }

    fn bind(&self) -> Result<ListenerType, ZmqError> {
        let listener =
            TcpListener::bind(&self.address).map_err(|e| ZmqError::BindError(e.to_string()))?;
        Ok(ListenerType::TcpListener(listener))
    }
}
