use crate::{
    communication_types::comm_trait::CommunicationTrait,
    socket_types::{
        address::SocketAddrType, listener::ListenerType,
        socket_heartbeat_config::SocketHeartBeatConfig, stream::StreamType,
    },
    zmq_error::ZmqError,
    zmq_socket::ZmqSocket,
};
use std::{fmt::Debug, net::SocketAddr, str::FromStr};
use tokio::net::{TcpListener, TcpStream};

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
impl<Operation: Send + Sync> CommunicationTrait<Operation> for Tcp {
    fn address(&self) -> Result<&str, ZmqError> {
        Ok(&self.address)
    }

    async fn bind(&self) -> Result<ListenerType, ZmqError> {
        let listener = TcpListener::bind(&self.address)
            .await
            .map_err(|e| ZmqError::BindError(e.to_string()))?;

        Ok(ListenerType::TcpListener(listener))
    }

    async fn connect(
        &self,
        heartbeat_config: Option<SocketHeartBeatConfig>,
    ) -> Result<ZmqSocket<Operation>, ZmqError> {
        let stream = TcpStream::connect(&self.address)
            .await
            .map_err(|e| ZmqError::ConnectError(e.to_string()))?;
        let addr = SocketAddr::from_str(<Self as CommunicationTrait<Operation>>::address(self)?)
            .map_err(|e| ZmqError::ConnectError(e.to_string()))?;

        Ok(ZmqSocket::new(
            StreamType::TcpStream(stream),
            SocketAddrType::TcpSockAddr(addr),
            heartbeat_config,
        )
        .await)
    }
}
