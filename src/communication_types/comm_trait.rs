use crate::{
    socket_types::{listener::ListenerType, socket_heartbeat_config::SocketHeartBeatConfig},
    zmq_error::ZmqError,
    zmq_socket::ZmqSocket,
};
use std::fmt::Debug;

#[async_trait::async_trait]
pub(crate) trait CommunicationTrait<Operation>: Send + Sync {
    fn address(&self) -> Result<&str, ZmqError>;
    async fn bind(&self) -> Result<ListenerType, ZmqError>;
    async fn connect(
        &self,
        heartbeat_config: Option<SocketHeartBeatConfig>,
    ) -> Result<ZmqSocket<Operation>, ZmqError>;
}

impl<Operation> Debug for dyn CommunicationTrait<Operation> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:#?}", self.address())
    }
}
