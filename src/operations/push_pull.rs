//! PUSH does a round-robin amongst all its connected PULL sockets.
//! The PUSH - PULL pair is a point to point link of equal peers.

use crate::{
    operations::zmq_operations::{Pull, Push},
    zmq_error::ZmqError,
    zmq_socket::ZmqSocket,
};
use std::{
    collections::VecDeque,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::sync::mpsc;

static COUNTER: AtomicUsize = AtomicUsize::new(0);
const CHANNEL_BUFFER: usize = 1024;

#[derive(Debug, Default, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ClientId(usize);

#[derive(Debug, Clone)]
struct ClientInfo {
    id: ClientId,
    data_tx: mpsc::Sender<Arc<[u8]>>,
}

impl ClientInfo {
    fn new(id: ClientId, data_tx: mpsc::Sender<Arc<[u8]>>) -> Self {
        Self { id, data_tx }
    }

    fn id(&self) -> ClientId {
        self.id.clone()
    }
}

#[derive(Debug, Default)]
pub struct ZmqPushSocket {
    clients: VecDeque<ClientInfo>,
    next_client_id: ClientId,
}

#[derive(Debug)]
pub struct ZmqPullSocket {
    client: ZmqSocket<Pull>,
}

impl ZmqPushSocket {
    pub fn new() -> Self {
        Self {
            ..Default::default()
        }
    }

    pub fn add_client(&mut self, mut client: ZmqSocket<Push>) -> Result<ClientId, ZmqError> {
        let client_id = ClientId(COUNTER.fetch_add(1, Ordering::Relaxed));
        let (tx, mut rx) = mpsc::channel(CHANNEL_BUFFER);
        let client_info = ClientInfo::new(client_id, tx);
        self.clients.push_back(client_info.clone());

        tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                client.zmq_send(&msg).await?;
            }
            Ok::<(), ZmqError>(())
        });

        Ok(client_info.id())
    }

    pub fn remove_client(&mut self, client_info: ClientId) -> Result<(), ZmqError> {
        let index = self
            .clients
            .iter()
            .position(|info| info.id() == client_info)
            .ok_or(ZmqError::PushError("ClientId absent".to_string()))?;
        self.clients.remove(index);

        // Index decrement logic:
        // Clients: [Client1, Client2, Client3]
        // next_client_id = 1  // Client2 is next
        // Remove Client3 (index 2). Resulting clients are:
        // Clients: [Client1, Client2]
        // Client2 should still be next, so the index should remain 1.
        if index < self.next_client_id.0 {
            self.next_client_id = ClientId(self.next_client_id.0.wrapping_sub(1));
        }
        if self.next_client_id.0 >= self.clients.len() || self.clients.is_empty() {
            self.next_client_id = ClientId(0);
        }

        Ok(())
    }

    pub fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        // When no peers are available, sending blocks or returns an error.
        // Messages must not simply be accepted and discarded or indefinitely buffered globally.
        if self.clients.is_empty() {
            return Err(ZmqError::SendError(
                "[PUSH SEND]: No clients found".to_string(),
            ));
        }

        // Send the messages in the message queue to the clients
        let client_info = self
            .clients
            .get_mut(self.next_client_id.0)
            .ok_or(ZmqError::SendError("No client found".to_string()))?;
        client_info
            .data_tx
            .try_send(Arc::from(buf))
            .map_err(|e| ZmqError::SendError(e.to_string()))?;

        // Increase the next client id
        self.next_client_id = ClientId(self.next_client_id.0.wrapping_add(1));
        if self.next_client_id.0 >= self.clients.len() || self.clients.is_empty() {
            self.next_client_id = ClientId(0);
        }

        Ok(())
    }
}

impl ZmqPullSocket {
    pub fn new(client: ZmqSocket<Pull>) -> Self {
        Self { client }
    }

    pub async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        self.client.zmq_receive(buf).await
    }
}
