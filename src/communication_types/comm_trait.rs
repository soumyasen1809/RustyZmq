use crate::{
    socket_types::{connect_params::ZmqConnectParams, listener::ListenerType},
    zmq_error::ZmqError,
};
use std::fmt::Debug;

#[async_trait::async_trait]
pub(crate) trait CommunicationTrait: Send + Sync {
    fn address(&self) -> Result<&str, ZmqError>;
    async fn bind(&self) -> Result<ListenerType, ZmqError>;
    async fn connect(&self) -> Result<ZmqConnectParams, ZmqError>;
}

impl Debug for dyn CommunicationTrait {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:#?}", self.address())
    }
}
