use crate::{
    communication_types::comm_trait::{CommunicationTrait, ZmqConnectParams},
    socket_types::{
        address::SocketAddrType, listener::ListenerType, stream::stream_type::StreamType,
    },
    zmq_error::ZmqError,
};

pub(crate) const FAKE_COMM_ADDR: &str = "rusty_fake";
const MAX_BUF_SIZE: usize = 1024;

#[derive(Debug)]
pub struct FakeCommProcess {
    address: String,
}

impl FakeCommProcess {
    pub fn new(address: String) -> Self {
        Self { address }
    }
}

#[async_trait::async_trait]
impl CommunicationTrait for FakeCommProcess {
    fn address(&self) -> Result<&str, ZmqError> {
        Ok(FAKE_COMM_ADDR)
    }
    async fn bind(&self) -> Result<ListenerType, ZmqError> {
        Ok(ListenerType::FakeCommListener)
    }
    async fn connect(&self) -> Result<ZmqConnectParams, ZmqError> {
        let (fake_client_stream, fake_server_stream) = tokio::io::duplex(MAX_BUF_SIZE);
        let fake_socket_addr = SocketAddrType::FakeCommAddr;
        Ok(ZmqConnectParams::new(fake_client_stream, fake_socket_addr))
    }
}
