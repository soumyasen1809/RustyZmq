use crate::{
    communication_types::comm_trait::CommunicationTrait,
    socket_types::{
        address::SocketAddrType, connect_params::ZmqConnectParams, listener::ListenerType,
        stream::stream_type::StreamType,
    },
    zmq_error::ZmqError,
};
use std::{fmt::Debug, net::SocketAddr, str::FromStr};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::Mutex,
};
use tokio_util::sync::CancellationToken;

#[derive(Debug)]
pub(crate) struct Tcp {
    address: String,
}

impl Tcp {
    pub(crate) fn new(address: String) -> Self {
        Self { address }
    }
}

#[async_trait::async_trait]
impl CommunicationTrait for Tcp {
    fn address(&self) -> Result<&str, ZmqError> {
        Ok(&self.address)
    }

    async fn bind(&self) -> Result<ListenerType, ZmqError> {
        let listener = TcpListener::bind(&self.address)
            .await
            .map_err(|e| ZmqError::BindError(e.to_string()))?;

        let cancel_token = CancellationToken::new();

        Ok(ListenerType::TcpListener {
            listener: Mutex::new(Some(listener)),
            cancel_token,
        })
    }

    async fn connect(&self) -> Result<ZmqConnectParams, ZmqError> {
        let stream = TcpStream::connect(&self.address)
            .await
            .map_err(|e| ZmqError::ConnectError(e.to_string()))?;
        let addr = SocketAddr::from_str(Self::address(self)?)
            .map_err(|e| ZmqError::ConnectError(e.to_string()))?;

        Ok(ZmqConnectParams::new(
            StreamType::TcpStream(stream),
            SocketAddrType::TcpSockAddr(addr),
        ))
    }
}
