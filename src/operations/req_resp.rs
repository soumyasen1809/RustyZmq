use crate::{
    operations::zmq_operations::{Req, Resp},
    zmq_error::ZmqError,
    zmq_socket::ZmqSocket,
};

#[derive(Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
enum RequestState {
    #[default]
    Sent,
    PendingReply,
}

#[derive(Debug)]
pub struct ZmqRequestSocket {
    client: ZmqSocket<Req>,
    is_reply_sent: RequestState,
}

#[derive(Debug)]
pub struct ZmqResponseSocket {
    client: ZmqSocket<Resp>,
}

impl ZmqRequestSocket {
    pub fn new(client: ZmqSocket<Req>) -> Self {
        Self {
            client,
            is_reply_sent: Default::default(),
        }
    }

    pub fn zmq_request(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        if self.is_reply_sent == RequestState::Sent {
            self.client.zmq_send(buf)?;
            self.is_reply_sent = RequestState::PendingReply;

            let buf_len = buf.len();
            let mut recv_buf = [0_u8; 8];
            self.client.zmq_receive(&mut recv_buf)?;
            let recv_len = usize::from_be_bytes(recv_buf);
            log::debug!("Received message length: {recv_len:#?}; expected buf_len: {buf_len:#?}");
            self.is_reply_sent = RequestState::Sent;
        }

        Ok(())
    }
}

impl ZmqResponseSocket {
    pub fn new(client: ZmqSocket<Resp>) -> Self {
        Self { client }
    }

    pub fn zmq_response(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        let recv_bytes = self.client.zmq_receive(buf)?;
        let send_buf = [0_u8; 8];
        self.client.zmq_send(&send_buf)?;

        Ok(recv_bytes)
    }
}
