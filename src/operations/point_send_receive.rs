use crate::{
    operations::zmq_operations::{PointReceive, PointSend},
    zmq_error::ZmqError,
    zmq_socket::ZmqSocket,
};

#[derive(Debug)]
pub struct ZmqPointSenderSocket {
    sender: ZmqSocket<PointSend>,
}

#[derive(Debug)]
pub struct ZmqPointReceiverSocket {
    reciever: ZmqSocket<PointReceive>,
}

impl ZmqPointSenderSocket {
    pub fn new(sender: ZmqSocket<PointSend>) -> Self {
        Self { sender }
    }

    pub async fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        self.sender.zmq_send(buf).await
    }
}

impl ZmqPointReceiverSocket {
    pub fn new(reciever: ZmqSocket<PointReceive>) -> Self {
        Self { reciever }
    }

    pub async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        self.reciever.zmq_receive(buf).await
    }
}
