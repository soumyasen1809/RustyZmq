use std::{collections::HashMap, sync::OnceLock};
use tokio::{
    io::DuplexStream,
    sync::{Mutex, mpsc},
};
use tokio_util::sync::CancellationToken;

use crate::{
    communication_types::comm_trait::CommunicationTrait,
    socket_types::{
        address::SocketAddrType, connect_params::ZmqConnectParams, listener::ListenerType,
        stream::stream_type::StreamType,
    },
    zmq_error::ZmqError,
};

const MAX_BUF_SIZE: usize = 1024;
const MAX_CHANNEL_SIZE: usize = 10;

pub(crate) type FakeCommMap = Mutex<HashMap<String, mpsc::Sender<DuplexStream>>>;

static FAKE_COMM_REGISTRY: OnceLock<FakeCommMap> = OnceLock::new();

pub(crate) fn fake_registry() -> &'static FakeCommMap {
    FAKE_COMM_REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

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
        Ok(&self.address)
    }
    async fn bind(&self) -> Result<ListenerType, ZmqError> {
        let (tx, rx) = mpsc::channel(MAX_CHANNEL_SIZE);

        {
            let mut guard = fake_registry().lock().await;
            if guard.contains_key(&self.address) {
                return Err(ZmqError::BindError(format!(
                    "Fake address: {:#?} already connected",
                    self.address.clone()
                )));
            }
            guard.insert(self.address.clone(), tx);
        }

        let cancel_token = CancellationToken::new();

        Ok(ListenerType::FakeCommListener {
            listener: Mutex::new(Some(rx)),
            cancel_token,
            address: self.address.clone(),
        })
    }
    async fn connect(&self) -> Result<ZmqConnectParams, ZmqError> {
        let (fake_client_stream, fake_server_stream) = tokio::io::duplex(MAX_BUF_SIZE);

        let sender = {
            let guard = fake_registry().lock().await;
            guard.get(&self.address).cloned().ok_or_else(|| {
                ZmqError::ConnectError(format!("Fake listener not found: {:#?}", self.address))
            })?
        };

        sender
            .send(fake_server_stream)
            .await
            .map_err(|e| ZmqError::SendError(e.to_string()))?;

        Ok(ZmqConnectParams::new(
            StreamType::FakeCommStream(fake_client_stream),
            SocketAddrType::FakeCommAddr(self.address.clone()),
        ))
    }
}
