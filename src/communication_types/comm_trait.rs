use crate::{
    errors::ZmqError,
    socket_type::{ListenerType, StreamType},
};
use std::fmt::Debug;

pub(crate) trait CommunicationTrait {
    fn address(&self) -> &str;
    fn bind(&self) -> Result<ListenerType, ZmqError>;
    fn connect(&self) -> Result<StreamType, ZmqError>;
}

impl Debug for dyn CommunicationTrait {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:#?}", self.address())
    }
}
