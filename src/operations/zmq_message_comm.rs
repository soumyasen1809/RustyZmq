use crate::zmq_error::ZmqError;
use std::{sync::Arc, time::Duration};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

/// <https://www.rfc-editor.org/info/rfc2812/#section-3.7.2>
/// The PING command is used to test the presence of an active client or
/// server at the other end of the connection.
/// When a PING message is received, the appropriate PONG message MUST be
/// sent as reply to server1 (server which sent the PING message out)
/// as soon as possible.
pub enum MessageType {
    HeartBeatPing,
    HeartBeatPong,
    Data(Arc<[u8]>),
}

pub(crate) async fn zmq_send(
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

pub(crate) async fn zmq_receive(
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
                        if data.len() > buf.len() {
                            return Err(ZmqError::ReceiveError("Received message len can not fit biffer len}".to_string()));
                        } else {
                            buf[..data.len()].copy_from_slice(&data);
                        }
                        Ok(data.len())
                    },
                    None => Err(ZmqError::ReceiveError("Channel closed".to_string())),
                }
            }
    };

    timer_handle.abort();

    recv_result
}
