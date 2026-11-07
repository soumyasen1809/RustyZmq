use crate::{socket_types::stream::StreamType, zmq_error::ZmqError, zmq_socket::ZmqSocket};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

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
        zmq_send(self.stream_mut(), buf).await
    }
}

impl ZmqSocket<PointReceive> {
    pub(crate) async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        zmq_receive(self.stream_mut(), buf).await
    }
}

impl ZmqSocket<Push> {
    pub(crate) async fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        zmq_send(self.stream_mut(), buf).await
    }
}

impl ZmqSocket<Pull> {
    pub(crate) async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        zmq_receive(self.stream_mut(), buf).await
    }
}

impl ZmqSocket<Pub> {
    pub(crate) async fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        zmq_send(self.stream_mut(), buf).await
    }
    pub(crate) async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        zmq_receive(self.stream_mut(), buf).await
    }
}

impl ZmqSocket<Sub> {
    pub(crate) async fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        zmq_send(self.stream_mut(), buf).await
    }
    pub(crate) async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        zmq_receive(self.stream_mut(), buf).await
    }
}

impl ZmqSocket<Req> {
    pub(crate) async fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        zmq_send(self.stream_mut(), buf).await
    }
    pub(crate) async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        zmq_receive(self.stream_mut(), buf).await
    }
}

impl ZmqSocket<Resp> {
    pub(crate) async fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        zmq_send(self.stream_mut(), buf).await
    }
    pub(crate) async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        zmq_receive(self.stream_mut(), buf).await
    }
}

async fn zmq_send(stream: &mut StreamType, buf: &[u8]) -> Result<(), ZmqError> {
    let header = buf.len().to_be_bytes();
    match stream {
        StreamType::TcpStream(tcp_st) => {
            tcp_st
                .write_all(&header)
                .await
                .map_err(|e| ZmqError::SendError(e.to_string()))?;
            tcp_st
                .write_all(buf)
                .await
                .map_err(|e| ZmqError::SendError(e.to_string()))
        }
        StreamType::UnixStream(unix_st) => {
            unix_st
                .write_all(&header)
                .await
                .map_err(|e| ZmqError::SendError(e.to_string()))?;
            unix_st
                .write_all(buf)
                .await
                .map_err(|e| ZmqError::SendError(e.to_string()))
        }
    }
}

async fn zmq_receive(stream: &mut StreamType, buf: &mut [u8]) -> Result<usize, ZmqError> {
    let mut header_bytes = [0_u8; 8];
    match stream {
        StreamType::TcpStream(tcp_st) => {
            tcp_st
                .read_exact(&mut header_bytes)
                .await
                .map_err(|e| ZmqError::ReceiveError(e.to_string()))?;
            let header = usize::from_be_bytes(header_bytes);
            tracing::debug!("[ZMQ RECEIVE]: Incoming payload of len: {header}");
            if buf.len() < header {
                return Err(ZmqError::ReceiveError(format!(
                    "Receive data len: {header} will not fit buffer of len: {}",
                    buf.len()
                )));
            }
            tcp_st
                .read_exact(&mut buf[..header])
                .await
                .map_err(|e| ZmqError::ReceiveError(e.to_string()))?;
            Ok(header)
        }
        StreamType::UnixStream(unix_st) => {
            unix_st
                .read_exact(&mut header_bytes)
                .await
                .map_err(|e| ZmqError::ReceiveError(e.to_string()))?;
            let header = usize::from_be_bytes(header_bytes);
            tracing::debug!("[ZMQ RECEIVE]: Incoming payload of len: {header}");
            if buf.len() < header {
                return Err(ZmqError::ReceiveError(format!(
                    "Receive data len: {header} will not fit buffer of len: {}",
                    buf.len()
                )));
            }
            unix_st
                .read_exact(&mut buf[..header])
                .await
                .map_err(|e| ZmqError::ReceiveError(e.to_string()))?;

            Ok(header)
        }
    }
}
