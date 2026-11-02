//! PUSH does a round-robin amongst all its connected PULL sockets.
//! The PUSH - PULL pair is a point to point link of equal peers.

use crate::{
    operations::all_operations::{Pull, Push},
    zmq_error::ZmqError,
    zmq_socket::ZmqSocket,
};
use std::collections::VecDeque;

#[derive(Debug, Default)]
pub struct ZmqPushSocket {
    message_queue: VecDeque<Vec<u8>>,
    clients: Vec<ZmqSocket<Push>>,
    next_client_id: usize,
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

    pub fn add_client(&mut self, client: ZmqSocket<Push>) {
        self.clients.push(client)
    }

    pub fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        // Add the msg to send to the message queue
        self.push_msg(buf);

        if self.clients.is_empty() {
            log::warn!("[PUSH SEND]: No clients found");
            return Ok(());
        }

        // Send the messages in the message queue to the clients
        while let Some(msg) = self.pop_msg() {
            let client = self
                .clients
                .get_mut(self.next_client_id)
                .ok_or(ZmqError::SendError("No client found".to_string()))?;
            client.zmq_send(&msg)?;

            // Increase the next client id
            self.next_client_id = self.next_client_id.wrapping_add(1);
            if self.next_client_id >= self.clients.len() {
                self.next_client_id = 0;
            }
        }

        Ok(())
    }
}

impl ZmqPullSocket {
    pub fn new(client: ZmqSocket<Pull>) -> Self {
        Self { client }
    }

    pub fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        self.client.zmq_receive(buf)
    }
}
