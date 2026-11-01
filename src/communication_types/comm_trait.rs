use crate::{socket_types::listener::ListenerType, zmq_error::ZmqError, zmq_socket::ZmqSocket};
use std::fmt::Debug;

pub(crate) trait CommunicationTrait<Operation> {
    fn address(&self) -> Result<&str, ZmqError>;
    fn bind(&self) -> Result<ListenerType, ZmqError>;
    fn unbind(&self) -> Result<(), ZmqError>;
    fn connect(&self) -> Result<ZmqSocket<Operation>, ZmqError>;
}

impl<Operation> Debug for dyn CommunicationTrait<Operation> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:#?}", self.address())
    }
}
