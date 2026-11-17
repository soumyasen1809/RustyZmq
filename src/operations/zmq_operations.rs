use crate::{
    zmq_error::ZmqError,
    zmq_socket::{MessageType, ZmqSocket},
};
use std::{sync::Arc, time::Duration};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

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
        zmq_send(&self.send_stream_tx(), buf, timeout).await
    }
}

impl ZmqSocket<PointReceive> {
    pub(crate) async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        let timeout = self.socket_timeout().receive_timeout();
        zmq_receive(&mut self.recv_stream_rx(), buf, timeout).await
    }
}

impl ZmqSocket<Push> {
    pub(crate) async fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        let timeout = self.socket_timeout().send_timeout();
        zmq_send(&self.send_stream_tx(), buf, timeout).await
    }
}

impl ZmqSocket<Pull> {
    pub(crate) async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        let timeout = self.socket_timeout().receive_timeout();
        zmq_receive(&mut self.recv_stream_rx(), buf, timeout).await
    }
}

impl ZmqSocket<Pub> {
    pub(crate) async fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        let timeout = self.socket_timeout().send_timeout();
        zmq_send(&self.send_stream_tx(), buf, timeout).await
    }
    pub(crate) async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        let timeout = self.socket_timeout().receive_timeout();
        zmq_receive(&mut self.recv_stream_rx(), buf, timeout).await
    }
}

impl ZmqSocket<Sub> {
    pub(crate) async fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        let timeout = self.socket_timeout().send_timeout();
        zmq_send(&self.send_stream_tx(), buf, timeout).await
    }
    pub(crate) async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        let timeout = self.socket_timeout().receive_timeout();
        zmq_receive(&mut self.recv_stream_rx(), buf, timeout).await
    }
}

impl ZmqSocket<Req> {
    pub(crate) async fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        let timeout = self.socket_timeout().send_timeout();
        zmq_send(&self.send_stream_tx(), buf, timeout).await
    }
    pub(crate) async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        let timeout = self.socket_timeout().receive_timeout();
        zmq_receive(&mut self.recv_stream_rx(), buf, timeout).await
    }
}

impl ZmqSocket<Resp> {
    pub(crate) async fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        let timeout = self.socket_timeout().send_timeout();
        zmq_send(self.send_stream_tx(), buf, timeout).await
    }
    pub(crate) async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        let timeout = self.socket_timeout().receive_timeout();
        zmq_receive(&mut self.recv_stream_rx(), buf, timeout).await
    }
}

async fn zmq_send(
    stream: &mpsc::Sender<MessageType>,
    buf: &[u8],
    timeout: Option<Duration>,
) -> Result<(), ZmqError> {
    let cancel_token = CancellationToken::new();
    let cancel_token_clone = cancel_token.clone();

    let timer_handle = tokio::spawn(async move {
        if timeout.is_some() {
            tokio::time::sleep(timeout.unwrap_or_default()).await;
            cancel_token.cancel();
        }
    });

    let send_result = tokio::select! {
            _ = cancel_token_clone.cancelled() => {
                Err(ZmqError::Timeout(timeout.unwrap_or_default()))
            }
            write_result = stream.send(MessageType::Data(Arc::from(buf))) => {
                write_result.map_err(|e| ZmqError::SendError(e.to_string()))
            }
    };

    timer_handle.abort();

    send_result
}

async fn zmq_receive(
    stream: &mut mpsc::Receiver<Arc<[u8]>>,
    buf: &mut [u8],
    timeout: Option<Duration>,
) -> Result<usize, ZmqError> {
    let cancel_token = CancellationToken::new();
    let cancel_token_clone = cancel_token.clone();

    let timer_handle = tokio::spawn(async move {
        if timeout.is_some() {
            tokio::time::sleep(timeout.unwrap_or_default()).await;
            cancel_token.cancel();
        }
    });

    let recv_result = tokio::select! {
            _ = cancel_token_clone.cancelled() => {
                Err(ZmqError::Timeout(timeout.unwrap_or_default()))
            }
            read_result = stream.recv() => {
                match read_result {
                    Some(data) => {
                        buf[..data.len()].copy_from_slice(&data);
                        Ok(data.len())
                    },
                    None => Err(ZmqError::ReceiveError("Channel closed".to_string())),
                }
            }
    };

    timer_handle.abort();

    recv_result
}
