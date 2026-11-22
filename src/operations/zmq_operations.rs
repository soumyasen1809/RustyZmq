use crate::{
    operations::zmq_message_comm::{zmq_receive, zmq_send},
    zmq_error::ZmqError,
    zmq_socket::ZmqSocket,
};

#[derive(Debug)]
pub struct PointSend;

#[derive(Debug)]
pub struct PointReceive;

#[derive(Debug)]
pub struct Push;

#[derive(Debug)]
pub struct Pull;

#[derive(Debug)]
pub struct Pub;

#[derive(Debug)]
pub struct Sub;

#[derive(Debug)]
pub struct Req;

#[derive(Debug)]
pub struct Resp;

impl ZmqSocket<PointSend> {
    pub(crate) async fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        let timeout = self.socket_timeout().send_timeout();
        zmq_send(self.send_stream_tx(), buf, timeout).await
    }
}

impl ZmqSocket<PointReceive> {
    pub(crate) async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        let timeout = self.socket_timeout().receive_timeout();
        zmq_receive(self.recv_stream_rx(), buf, timeout).await
    }
}

impl ZmqSocket<Push> {
    pub(crate) async fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        let timeout = self.socket_timeout().send_timeout();
        zmq_send(self.send_stream_tx(), buf, timeout).await
    }
}

impl ZmqSocket<Pull> {
    pub(crate) async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        let timeout = self.socket_timeout().receive_timeout();
        zmq_receive(self.recv_stream_rx(), buf, timeout).await
    }
}

impl ZmqSocket<Pub> {
    pub(crate) async fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        let timeout = self.socket_timeout().send_timeout();
        zmq_send(self.send_stream_tx(), buf, timeout).await
    }
    pub(crate) async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        let timeout = self.socket_timeout().receive_timeout();
        zmq_receive(self.recv_stream_rx(), buf, timeout).await
    }
}

impl ZmqSocket<Sub> {
    pub(crate) async fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        let timeout = self.socket_timeout().send_timeout();
        zmq_send(self.send_stream_tx(), buf, timeout).await
    }
    pub(crate) async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        let timeout = self.socket_timeout().receive_timeout();
        zmq_receive(self.recv_stream_rx(), buf, timeout).await
    }
}

impl ZmqSocket<Req> {
    pub(crate) async fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        let timeout = self.socket_timeout().send_timeout();
        zmq_send(self.send_stream_tx(), buf, timeout).await
    }
    pub(crate) async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        let timeout = self.socket_timeout().receive_timeout();
        zmq_receive(self.recv_stream_rx(), buf, timeout).await
    }
}

impl ZmqSocket<Resp> {
    pub(crate) async fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        let timeout = self.socket_timeout().send_timeout();
        zmq_send(self.send_stream_tx(), buf, timeout).await
    }
    pub(crate) async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        let timeout = self.socket_timeout().receive_timeout();
        zmq_receive(self.recv_stream_rx(), buf, timeout).await
    }
}
