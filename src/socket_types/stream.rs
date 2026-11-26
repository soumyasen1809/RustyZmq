use crate::{
    operations::zmq_message_comm::MessageType,
    socket_types::socket_heartbeat_config::SocketHeartBeatConfig, zmq_error::ZmqError,
};
use std::{array::TryFromSliceError, sync::Arc};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    sync::mpsc,
    time::Instant,
};

const HEADER_LEN: usize = 8;
const BUFFER_CAPACITY: usize = 1024;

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

    // Takes ownership of self
    pub(crate) async fn handle_stream_data(
        self,
        send_stream_rx: &mut mpsc::Receiver<MessageType>,
        recv_stream_tx: &mpsc::Sender<Arc<[u8]>>,
        heartbeat_config: &SocketHeartBeatConfig,
    ) -> Result<(), ZmqError> {
        let (read_stream, write_steam) = self.split();
        stream_data_read_write(
            read_stream,
            write_steam,
            send_stream_rx,
            recv_stream_tx,
            heartbeat_config,
        )
        .await
    }
}

// Since `handle_stream_data` takes ownership of self,
// `stream_data_read_write` also takes ownership of
// `read_stream` and `write_stream`
async fn stream_data_read_write<R, W>(
    mut read_stream: R,
    mut write_stream: W,
    send_stream_rx: &mut mpsc::Receiver<MessageType>,
    recv_stream_tx: &mpsc::Sender<Arc<[u8]>>,
    heartbeat_config: &SocketHeartBeatConfig,
) -> Result<(), ZmqError>
where
    R: AsyncRead + std::marker::Unpin,
    W: AsyncWrite + std::marker::Unpin,
{
    let mut heartbeat_interval = tokio::time::interval(heartbeat_config.heartbeat_interval());
    let mut ping_send_instance = None;
    let mut heartbeat_skip_counter = 0_u32;

    let mut read_frame = ReadFrame::new();

    loop {
        // Calculate exponential backoff at the start of the loop
        let heartbeat_retry_timeout = heartbeat_config
            .reconnection_backoff()
            .checked_mul(2_u32.pow(heartbeat_skip_counter))
            .ok_or(ZmqError::ReceiveError(
                "Unable to scale Reconnection backoff timer with heartbeat skip counter"
                    .to_string(),
            ))?;

        tokio::select! {
            // Application message from send_stream_rx:
            // Write it to the TCP connection.
            recv_data = send_stream_rx.recv() => {
                // Write to TCP
                match recv_data {
                    Some(data_bytes) => {
                        write_message_type_data(&mut write_stream, data_bytes).await?;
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
            msg = read_frame.recv_incoming_data(&mut read_stream) => {
                // Check what MessageType is received
                match msg? {
                    MessageType::HeartBeatPing => {
                        write_message_type_data(&mut write_stream, MessageType::HeartBeatPong).await?;
                    },
                    MessageType::HeartBeatPong => {
                        // If Pong returns after the HEARTBEAT_THRESHOLD, then
                        // mark connection as unresponsive
                        let pong_recv_interval = Instant::now()
                            - ping_send_instance.ok_or(ZmqError::HeartbeatError(
                                "Old heartbeat instant not found".to_string(),
                            ))?;
                        if pong_recv_interval > heartbeat_config.heartbeat_timeout() + heartbeat_retry_timeout {
                            retry_exponential_backoff(
                                &mut write_stream,
                                &mut heartbeat_skip_counter,
                                &mut ping_send_instance,
                                heartbeat_config,
                            )
                            .await?;
                        } else {
                            ping_send_instance = None;    // reset the value to the current instance
                            heartbeat_skip_counter = 0;   // reset the heartbeat skip counter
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
                write_message_type_data(&mut write_stream, MessageType::HeartBeatPing).await?;
                // Record the timestamp of receiving the ping
                ping_send_instance = Some(Instant::now());
            },

            // Sleep for Heartbeat threshold - If no heartbeat returns within this threshold, disconnect client
            _ = tokio::time::sleep_until(
                ping_send_instance.unwrap_or(Instant::now()) + heartbeat_config.heartbeat_timeout() + heartbeat_retry_timeout,
            ) => {
                retry_exponential_backoff(
                    &mut write_stream,
                    &mut heartbeat_skip_counter,
                    &mut ping_send_instance,
                    heartbeat_config,
                )
                .await?;
        }}
    }
}

async fn retry_exponential_backoff<W>(
    writer: &mut W,
    heartbeat_skip_counter: &mut u32,
    ping_send_instance: &mut Option<Instant>,
    heartbeat_config: &SocketHeartBeatConfig,
) -> Result<(), ZmqError>
where
    W: AsyncWrite + std::marker::Unpin,
{
    tracing::error!("Heartbeat not received within timeout");
    // If heartbeat is missed, but the skip count is within limits, send the Ping message again.
    // and increase the skip counter. Else, return Error
    if *heartbeat_skip_counter >= heartbeat_config.heartbeat_skip_cutoff() {
        return Err(ZmqError::HeartBeatRetryFinished(
            heartbeat_config.heartbeat_timeout(),
        ));
    } else {
        // Increase the skip counter
        *heartbeat_skip_counter += 1;
        // Write to TCP - PING
        write_message_type_data(writer, MessageType::HeartBeatPing).await?;
        // Record the timestamp of receiving the ping
        *ping_send_instance = Some(Instant::now());
    }

    Ok(())
}

async fn write_message_type_data<W>(writer: &mut W, data: MessageType) -> Result<(), ZmqError>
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

#[derive(Debug)]
pub(crate) struct ReadFrame {
    buf: [u8; HEADER_LEN + BUFFER_CAPACITY],
    bytes_filled: usize,
}

impl ReadFrame {
    pub(crate) fn new() -> Self {
        Self {
            buf: [0_u8; HEADER_LEN + BUFFER_CAPACITY],
            bytes_filled: 0,
        }
    }

    pub(crate) async fn recv_incoming_data<R>(
        &mut self,
        reader: &mut R,
    ) -> Result<MessageType, ZmqError>
    where
        R: AsyncRead + std::marker::Unpin,
    {
        while self.bytes_filled < HEADER_LEN {
            let read_bytes_len = reader
                .read(&mut self.buf[self.bytes_filled..HEADER_LEN])
                .await
                .map_err(|e| ZmqError::ReceiveError(e.to_string()))?;
            if read_bytes_len == 0 {
                return Err(ZmqError::ConnectError("Connection closed".to_string()));
            }
            self.bytes_filled += read_bytes_len;
        }

        let receive_header_len = u64::from_be_bytes(
            self.buf[..HEADER_LEN]
                .try_into()
                .map_err(|e: TryFromSliceError| ZmqError::ConversionError(e.to_string()))?,
        ); // Convert from the received header_bytes to u64 type
        let recv_buf_msg_size = usize::try_from(receive_header_len)
            .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
        if recv_buf_msg_size > BUFFER_CAPACITY {
            return Err(ZmqError::ReceiveError(format!(
                "Receive data len: {recv_buf_msg_size} will not fit buffer of len: {}",
                self.buf.len()
            )));
        }

        let total_buf_len = HEADER_LEN + recv_buf_msg_size;

        while self.bytes_filled < total_buf_len {
            let read_bytes_len = reader
                .read(&mut self.buf[self.bytes_filled..total_buf_len])
                .await
                .map_err(|e| ZmqError::ReceiveError(e.to_string()))?;
            if read_bytes_len == 0 {
                return Err(ZmqError::ConnectError("Connection closed".to_string()));
            }
            self.bytes_filled += read_bytes_len;
        }

        let payload = &self.buf[HEADER_LEN..total_buf_len];
        let msg_type =
            match str::from_utf8(payload).map_err(|e| ZmqError::ConversionError(e.to_string()))? {
                "PING" => MessageType::HeartBeatPing,
                "PONG" => MessageType::HeartBeatPong,
                _ => MessageType::Data(Arc::from(payload)),
            };

        self.bytes_filled = 0; // Reset bytes_filled after processing a frame

        Ok(msg_type)
    }
}
