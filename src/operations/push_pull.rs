//! PUSH does a round-robin amongst all its connected PULL sockets.
//! The PUSH - PULL pair is a point to point link of equal peers.

use crate::{
    operations::zmq_operations::{Pull, Push},
    zmq_error::ZmqError,
    zmq_socket::ZmqSocket,
};
use std::{
    collections::VecDeque,
    sync::atomic::{AtomicUsize, Ordering},
};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

#[derive(Debug, Default, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ClientId(usize);

#[derive(Debug, Default)]
pub struct ZmqPushSocket {
    message_queue: VecDeque<Vec<u8>>,
    clients: Vec<(ClientId, ZmqSocket<Push>)>,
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

    pub(crate) fn push_msg(&mut self, msg: &[u8]) {
        self.message_queue.push_back(msg.to_vec());
    }

    pub(crate) fn pop_msg(&mut self) -> Option<Vec<u8>> {
        self.message_queue.pop_front()
    }

    pub fn add_client(&mut self, client: ZmqSocket<Push>) -> ClientId {
        let client_id = ClientId(COUNTER.fetch_add(1, Ordering::Relaxed));
        self.clients.push((client_id.clone(), client));
        client_id
    }

    pub fn remove_client(&mut self, client_id: ClientId) -> Result<(), ZmqError> {
        let index = self
            .clients
            .iter()
            .position(|(id, _)| id.clone() == client_id)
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

    pub async fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        // Add the msg to send to the message queue
        self.push_msg(buf);

        if self.clients.is_empty() {
            tracing::warn!("[PUSH SEND]: No clients found");
            return Ok(());
        }

        // Send the messages in the message queue to the clients
        while let Some(msg) = self.pop_msg() {
            let (_, client) = self
                .clients
                .get_mut(self.next_client_id.0)
                .ok_or(ZmqError::SendError("No client found".to_string()))?;
            client.zmq_send(&msg).await?;

            // Increase the next client id
            self.next_client_id = ClientId(self.next_client_id.0.wrapping_add(1));
            if self.next_client_id.0 >= self.clients.len() || self.clients.is_empty() {
                self.next_client_id = ClientId(0);
            }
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
