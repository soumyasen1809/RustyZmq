use crate::{socket_types::stream::StreamType, zmq_error::ZmqError, zmq_socket::ZmqSocket};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_util::sync::CancellationToken;

const DEFAULT_TIMEOUT_DURATION: Duration = Duration::from_secs(u64::MAX); // Equivalent to no timeout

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
        zmq_send(self.stream_mut(), buf, timeout).await
    }
}

impl ZmqSocket<PointReceive> {
    pub(crate) async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        let timeout = self.socket_timeout().receive_timeout();
        zmq_receive(self.stream_mut(), buf, timeout).await
    }
}

impl ZmqSocket<Push> {
    pub(crate) async fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        let timeout = self.socket_timeout().send_timeout();
        zmq_send(self.stream_mut(), buf, timeout).await
    }
}

impl ZmqSocket<Pull> {
    pub(crate) async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        let timeout = self.socket_timeout().receive_timeout();
        zmq_receive(self.stream_mut(), buf, timeout).await
    }
}

impl ZmqSocket<Pub> {
    pub(crate) async fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        let timeout = self.socket_timeout().send_timeout();
        zmq_send(self.stream_mut(), buf, timeout).await
    }
    pub(crate) async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        let timeout = self.socket_timeout().receive_timeout();
        zmq_receive(self.stream_mut(), buf, timeout).await
    }
}

impl ZmqSocket<Sub> {
    pub(crate) async fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        let timeout = self.socket_timeout().send_timeout();
        zmq_send(self.stream_mut(), buf, timeout).await
    }
    pub(crate) async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        let timeout = self.socket_timeout().receive_timeout();
        zmq_receive(self.stream_mut(), buf, timeout).await
    }
}

impl ZmqSocket<Req> {
    pub(crate) async fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        let timeout = self.socket_timeout().send_timeout();
        zmq_send(self.stream_mut(), buf, timeout).await
    }
    pub(crate) async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        let timeout = self.socket_timeout().receive_timeout();
        zmq_receive(self.stream_mut(), buf, timeout).await
    }
}

impl ZmqSocket<Resp> {
    pub(crate) async fn zmq_send(&mut self, buf: &[u8]) -> Result<(), ZmqError> {
        let timeout = self.socket_timeout().send_timeout();
        zmq_send(self.stream_mut(), buf, timeout).await
    }
    pub(crate) async fn zmq_receive(&mut self, buf: &mut [u8]) -> Result<usize, ZmqError> {
        let timeout = self.socket_timeout().receive_timeout();
        zmq_receive(self.stream_mut(), buf, timeout).await
    }
}

async fn zmq_send(
    stream: &mut StreamType,
    buf: &[u8],
    timeout: Option<Duration>,
) -> Result<(), ZmqError> {
    let cancel_token = CancellationToken::new();
    let cancel_token_clone = cancel_token.clone();
    let timeout = timeout.unwrap_or(DEFAULT_TIMEOUT_DURATION);

    let timer_handle = tokio::spawn(async move {
        tokio::time::sleep(timeout).await;
        cancel_token.cancel();
    });

    let send_header_len =
        u64::try_from(buf.len()).map_err(|e| ZmqError::ConversionError(e.to_string()))?; // Convert the send header_bytes to u64 type
    let header = send_header_len.to_be_bytes();

    let send_result = tokio::select! {
            _ = cancel_token_clone.cancelled() => {
                Err(ZmqError::Timeout(timeout))
            }
            write_result = async {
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
            } => write_result
    };

    timer_handle.abort();

    send_result
}

async fn zmq_receive(
    stream: &mut StreamType,
    buf: &mut [u8],
    timeout: Option<Duration>,
) -> Result<usize, ZmqError> {
    let cancel_token = CancellationToken::new();
    let cancel_token_clone = cancel_token.clone();
    let timeout = timeout.unwrap_or(DEFAULT_TIMEOUT_DURATION);

    let timer_handle = tokio::spawn(async move {
        tokio::time::sleep(timeout).await;
        cancel_token.cancel();
    });

    let mut header_bytes = [0_u8; 8];
    let recv_result = tokio::select! {
            _ = cancel_token_clone.cancelled() => {
                Err(ZmqError::Timeout(timeout))
            }
            read_result = async {
                match stream {
                    StreamType::TcpStream(tcp_st) => {
                        tcp_st
                            .read_exact(&mut header_bytes)
                            .await
                            .map_err(|e| ZmqError::ReceiveError(e.to_string()))?;
                        let receive_header_len = u64::from_be_bytes(header_bytes); // Convert from the received header_bytes to u64 type
                        let header_len = usize::try_from(receive_header_len)
                            .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
                        tracing::debug!("[ZMQ RECEIVE]: Incoming payload of len: {header_len}");
                        if buf.len() < header_len {
                            return Err(ZmqError::ReceiveError(format!(
                                "Receive data len: {header_len} will not fit buffer of len: {}",
                                buf.len()
                            )));
                        }
                        tcp_st
                            .read_exact(&mut buf[..header_len])
                            .await
                            .map_err(|e| ZmqError::ReceiveError(e.to_string()))?;
                        Ok(header_len)
                    }
                    StreamType::UnixStream(unix_st) => {
                        unix_st
                            .read_exact(&mut header_bytes)
                            .await
                            .map_err(|e| ZmqError::ReceiveError(e.to_string()))?;
                        let receive_header_len = u64::from_be_bytes(header_bytes); // Convert from received header_bytes to u64 type
                        let header_len = usize::try_from(receive_header_len)
                            .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
                        tracing::debug!("[ZMQ RECEIVE]: Incoming payload of len: {header_len}");
                        if buf.len() < header_len {
                            return Err(ZmqError::ReceiveError(format!(
                                "Receive data len: {header_len} will not fit buffer of len: {}",
                                buf.len()
                            )));
                        }
                        unix_st
                            .read_exact(&mut buf[..header_len])
                            .await
                            .map_err(|e| ZmqError::ReceiveError(e.to_string()))?;

                        Ok(header_len)
                    }
            }} => read_result
    };

    timer_handle.abort();

    recv_result
}
