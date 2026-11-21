use crate::{operations::zmq_message_comm::MessageType, zmq_error::ZmqError};
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    sync::mpsc,
    time::Instant,
};

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(2);
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(6);
const RECONNECTION_BACKOFF: Duration = Duration::from_secs(3);
const HEARTBEAT_SKIP_CUTOFF: u32 = 5;

#[derive(Debug)]
pub enum StreamType {
    UnixStream(tokio::net::UnixStream),
    TcpStream(tokio::net::TcpStream),
}

#[derive(Debug)]
pub(crate) enum ReaderStreamType {
    UnixReaderStream(tokio::net::unix::OwnedReadHalf),
    TCPReaderStream(tokio::net::tcp::OwnedReadHalf),
}

impl AsyncRead for ReaderStreamType {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::TCPReaderStream(r) => std::pin::Pin::new(r).poll_read(cx, buf),
            Self::UnixReaderStream(r) => std::pin::Pin::new(r).poll_read(cx, buf),
        }
    }
}

#[derive(Debug)]
pub(crate) enum WriterStreamType {
    UnixWriterStream(tokio::net::unix::OwnedWriteHalf),
    TCPWriterStream(tokio::net::tcp::OwnedWriteHalf),
}

impl AsyncWrite for WriterStreamType {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::TCPWriterStream(w) => std::pin::Pin::new(w).poll_write(cx, buf),
            Self::UnixWriterStream(w) => std::pin::Pin::new(w).poll_write(cx, buf),
        }
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::TCPWriterStream(w) => std::pin::Pin::new(w).poll_flush(cx),
            Self::UnixWriterStream(w) => std::pin::Pin::new(w).poll_flush(cx),
        }
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::TCPWriterStream(w) => std::pin::Pin::new(w).poll_shutdown(cx),
            Self::UnixWriterStream(w) => std::pin::Pin::new(w).poll_shutdown(cx),
        }
    }
}

impl StreamType {
    pub(crate) fn split(self) -> (ReaderStreamType, WriterStreamType) {
        match self {
            Self::TcpStream(tcp) => {
                let (r_half, w_half) = tcp.into_split();
                (
                    ReaderStreamType::TCPReaderStream(r_half),
                    WriterStreamType::TCPWriterStream(w_half),
                )
            }
            Self::UnixStream(unix) => {
                let (r_half, w_half) = unix.into_split();
                (
                    ReaderStreamType::UnixReaderStream(r_half),
                    WriterStreamType::UnixWriterStream(w_half),
                )
            }
        }
    }

    pub(crate) async fn handle_stream_data(
        self,
        mut send_stream_rx: mpsc::Receiver<MessageType>,
        recv_stream_tx: mpsc::Sender<Arc<[u8]>>,
    ) -> Result<(), ZmqError> {
        let (mut read_stream, mut write_steam) = self.split();
        let mut heartbeat_interval = tokio::time::interval(HEARTBEAT_INTERVAL);
        let mut ping_send_instance = None;
        let mut heartbeat_skip_counter = 0_u32;

        loop {
            // Calculate exponential backoff at the start of the loop
            let reconnection_timeout = RECONNECTION_BACKOFF
                .checked_mul(2_u32.pow(heartbeat_skip_counter))
                .ok_or(ZmqError::ReceiveError(
                    "Unable to multiple Reconnection backoff timer with heartbeat skip counter"
                        .to_string(),
                ))?;

            tokio::select! {
                // Application message from send_stream_rx:
                // Write it to the TCP connection.
                recv_data = send_stream_rx.recv() => {
                    // Write to TCP
                    match recv_data {
                        Some(data_bytes) => {
                            write_message_type_data(data_bytes, &mut write_steam).await?;
                        }
                        None => {
                            return Ok(());
                        }
                    }
                },

                // Incoming MessageType:
                // PING -> write PONG directly.
                // PONG -> update heartbeat status.
                // DATA -> forward through recv_stream_tx.
                msg = recv_incoming_data(&mut read_stream) => {
                    // Check what MessageType is received
                    match msg? {
                        MessageType::HeartBeatPing => {
                            write_message_type_data(MessageType::HeartBeatPong, &mut write_steam).await?;
                        },
                        MessageType::HeartBeatPong => {
                            // If Pong returns after the HEARTBEAT_THRESHOLD, then
                            // mark connection as unresponsive
                            let pong_recv_interval = Instant::now()
                                - ping_send_instance.ok_or(ZmqError::HeartbeatError(
                                    "Old heartbeat instant not found".to_string(),
                                ))?;
                            if pong_recv_interval > HEARTBEAT_TIMEOUT + reconnection_timeout {
                                tracing::error!("Heartbeat not received, retrying connection");
                                // If heartbeat is missed, but the skip count is within limits, send the Ping message again.
                                // and increase the skip counter. Else, return Error
                                if heartbeat_skip_counter >= HEARTBEAT_SKIP_CUTOFF
                                {
                                    return Err(ZmqError::ReceiveError(
                                        "PONG not received within {HEARTBEAT_TIMEOUT:#?}".to_string(),
                                    ));
                                } else {
                                    // Increase the skip counter
                                    heartbeat_skip_counter += 1;
                                    // Write to TCP - PING
                                    write_message_type_data(MessageType::HeartBeatPing, &mut write_steam).await?;
                                    // Record the timestamp of receiving the ping
                                    ping_send_instance = Some(Instant::now());
                                }
                            } else {
                                ping_send_instance = None;    // reset the value to the current instance
                            }
                        },
                        MessageType::Data(d) => {
                            recv_stream_tx.send(d).await.map_err(|e| ZmqError::SendError(e.to_string()))?;
                        },
                    }
                },

                // Heartbeat tick - Write PING directly.
                _ = heartbeat_interval.tick(), if ping_send_instance.is_none() => {
                    // Write to TCP - PING
                    write_message_type_data(MessageType::HeartBeatPing, &mut write_steam).await?;
                    // Record the timestamp of receiving the ping
                    ping_send_instance = Some(Instant::now());
                },

                // Sleep for Heartbeat threshold - If no heartbeat returns within this threshold, disconnect client
                _ = tokio::time::sleep_until(ping_send_instance.unwrap_or(Instant::now()) + HEARTBEAT_TIMEOUT + reconnection_timeout) => {
                    if heartbeat_skip_counter >= HEARTBEAT_SKIP_CUTOFF
                    {
                        return Err(ZmqError::ReceiveError(
                            format!("PONG not received within {HEARTBEAT_TIMEOUT:#?}"),
                        ));
                    } else {
                        // Increase the skip counter
                        heartbeat_skip_counter += 1;
                        // Write to TCP - PING
                        write_message_type_data(MessageType::HeartBeatPing, &mut write_steam).await?;
                        // Record the timestamp of receiving the ping
                        ping_send_instance = Some(Instant::now());
                    }
            }}
        }
    }
}

async fn write_message_type_data<W>(data: MessageType, writer: &mut W) -> Result<(), ZmqError>
where
    W: AsyncWrite + std::marker::Unpin,
{
    let buf = match data {
        MessageType::Data(d) => d.to_vec(),
        MessageType::HeartBeatPing => b"PING".to_vec(),
        MessageType::HeartBeatPong => b"PONG".to_vec(),
    };

    let send_header_len =
        u64::try_from(buf.len()).map_err(|e| ZmqError::ConversionError(e.to_string()))?; // Convert the send header_bytes to u64 type
    let header = send_header_len.to_be_bytes();
    writer
        .write_all(&header)
        .await
        .map_err(|e| ZmqError::SendError(e.to_string()))?;
    writer
        .write_all(buf.as_slice())
        .await
        .map_err(|e| ZmqError::SendError(e.to_string()))
}

async fn recv_incoming_data<R>(reader: &mut R) -> Result<MessageType, ZmqError>
where
    R: AsyncRead + std::marker::Unpin,
{
    let mut header_bytes = [0_u8; 8];
    let mut buf = [0_u8; 1024];
    reader
        .read_exact(&mut header_bytes)
        .await
        .map_err(|e| ZmqError::ReceiveError(e.to_string()))?;
    let receive_header_len = u64::from_be_bytes(header_bytes); // Convert from the received header_bytes to u64 type
    let header_len = usize::try_from(receive_header_len)
        .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
    if buf.len() < header_len {
        return Err(ZmqError::ReceiveError(format!(
            "Receive data len: {header_len} will not fit buffer of len: {}",
            buf.len()
        )));
    }
    reader
        .read_exact(&mut buf[..header_len])
        .await
        .map_err(|e| ZmqError::ReceiveError(e.to_string()))?;

    let msg_type = match str::from_utf8(&buf[..header_len])
        .map_err(|e| ZmqError::ConversionError(e.to_string()))?
    {
        "PING" => MessageType::HeartBeatPing,
        "PONG" => MessageType::HeartBeatPong,
        _ => MessageType::Data(Arc::from(&buf[..header_len])),
    };

    Ok(msg_type)
}
