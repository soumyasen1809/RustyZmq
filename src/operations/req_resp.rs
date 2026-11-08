//! The REQ socket cannot send another request before receiving its reply.
//! The RESP socket cannot receive another request before sending its reply.

use crate::{
    operations::zmq_operations::{Req, Resp},
    zmq_error::ZmqError,
    zmq_socket::ZmqSocket,
};

#[derive(Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
enum RequestState {
    #[default]
    Ready,
    PendingReply,
}

#[derive(Debug)]
pub struct ZmqRequestSocket {
    client: ZmqSocket<Req>,
    req_state: RequestState,
}

#[derive(Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
enum ResponseState {
    #[default]
    ReadyToReceive,
    PendingToSendResponse,
}

#[derive(Debug)]
pub struct ZmqResponseSocket {
    client: ZmqSocket<Resp>,
    resp_state: ResponseState,
}

impl ZmqRequestSocket {
    pub fn new(client: ZmqSocket<Req>) -> Self {
        Self {
            client,
            req_state: Default::default(),
        }
    }

    pub async fn zmq_request(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        if self.req_state != RequestState::Ready {
            return Err(ZmqError::ResponseError(
                "Request State is NOT ready".to_string(),
            ));
        }

        self.client.zmq_send(buf).await?;
        self.req_state = RequestState::PendingReply;

        Ok(())
    }

    pub async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        if self.req_state != RequestState::PendingReply {
            return Err(ZmqError::ResponseError(
                "Request State is NOT waiting for a response".to_string(),
            ));
        }

        let received_byte_len = self.client.zmq_receive(buf).await?;
        self.req_state = RequestState::Ready;

        Ok(received_byte_len)
    }
}

impl ZmqResponseSocket {
    pub fn new(client: ZmqSocket<Resp>) -> Self {
        Self {
            client,
            resp_state: Default::default(),
        }
    }

    pub async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        if self.resp_state != ResponseState::ReadyToReceive {
            return Err(ZmqError::ResponseError(
                "Response State is NOT ready to receive request".to_string(),
            ));
        }

        let received_byte_len = self.client.zmq_receive(buf).await?;
        self.resp_state = ResponseState::PendingToSendResponse;

        Ok(received_byte_len)
    }

    pub async fn zmq_response(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        if self.resp_state != ResponseState::PendingToSendResponse {
            return Err(ZmqError::ResponseError(
                "Response State is waiting to send response".to_string(),
            ));
        }

        self.client.zmq_send(buf).await?;
        self.resp_state = ResponseState::ReadyToReceive;

        Ok(())
    }
}
