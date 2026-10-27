use crate::errors::ZmqError;
use std::{fmt::Debug, net::TcpListener};

type IpAddress = String;

pub(crate) trait CommunicationTrait {
    fn bind(&self) -> Result<ListenerType, ZmqError>;
}

impl Debug for dyn CommunicationTrait {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:#?}", self)
    }
}

#[derive(Debug)]
pub(crate) enum ListenerType {
    // TODO: add the listener for IPC
    TcpListener(TcpListener),
}

#[derive(Debug)]
pub(crate) struct Ipc {}

impl Ipc {
    pub(crate) fn new() -> Self {
        Self {}
    }
}

impl CommunicationTrait for Ipc {
    fn bind(&self) -> Result<ListenerType, ZmqError> {
        todo!("Implement the listener for the IPC");
    }
}

#[derive(Debug)]
pub(crate) struct Tcp {
    address: IpAddress,
}

impl Tcp {
    pub(crate) fn new(address: IpAddress) -> Self {
        Self { address }
    }
}

impl CommunicationTrait for Tcp {
    fn bind(&self) -> Result<ListenerType, ZmqError> {
        let listener = TcpListener::bind(&self.address).map_err(ZmqError::BindError)?;
        Ok(ListenerType::TcpListener(listener))
    }
}
