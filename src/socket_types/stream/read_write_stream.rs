use crate::{
    diagnostics::metrics::get_metrics,
    operations::zmq_message_comm::MessageType,
    socket_types::{socket_heartbeat_config::SocketHeartBeatConfig, stream::read_frame::ReadFrame},
    zmq_error::ZmqError,
};
use std::sync::Arc;
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt},
    sync::mpsc,
    time::Instant,
};

// Since `handle_stream_data` takes ownership of self,
// `stream_data_read_write` also takes ownership of
// `read_stream` and `write_stream`
pub(crate) async fn stream_data_read_write<R, W>(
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
            // Application message from send_stream_tx:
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
                            get_metrics().add_heartbeat_timemout(1);
                            get_metrics().add_reconnection_attempts(1);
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
                get_metrics().add_heartbeat_timemout(1);
                get_metrics().add_reconnection_attempts(1);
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

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    const MAX_BUF_SIZE_DUPLEX: usize = 64;
    const TEST_CHANNEL_BUFFER: usize = 4;
    const MAX_PAYLOAD_SIZE: usize = 1024;
    const HEADER_LEN: usize = 8;

    #[tokio::test]
    async fn handle_stream_from_peer() -> Result<(), ZmqError> {
        let (endpoint_a, mut endpoint_b) = tokio::io::duplex(MAX_BUF_SIZE_DUPLEX);
        let (server, client) = tokio::io::split(endpoint_a);
        let (send_stream_tx, mut send_stream_rx) = mpsc::channel(TEST_CHANNEL_BUFFER);
        let (recv_stream_tx, mut recv_stream_rx) = mpsc::channel(TEST_CHANNEL_BUFFER);
        let heartbeat_config = SocketHeartBeatConfig::new();

        let task = tokio::spawn(async move {
            stream_data_read_write(
                server,
                client,
                &mut send_stream_rx,
                &recv_stream_tx,
                &heartbeat_config,
            )
            .await
        });

        let payload = b"Hello";
        let header = (payload.len() as u64).to_be_bytes();
        endpoint_b
            .write_all(&header)
            .await
            .map_err(|e| ZmqError::SocketTypeError(e.to_string()))?;
        endpoint_b
            .write_all(payload)
            .await
            .map_err(|e| ZmqError::SocketTypeError(e.to_string()))?;

        let received_val = recv_stream_rx
            .recv()
            .await
            .ok_or(ZmqError::ReceiveError("Received no data".to_string()))?;
        assert_eq!(received_val.as_ref(), payload);

        drop(send_stream_tx);

        task.await
            .map_err(|e| ZmqError::JoinHandleError(e.to_string()))??;

        Ok(())
    }

    #[tokio::test]
    async fn handle_stream_to_peer() -> Result<(), ZmqError> {
        let (endpoint_a, mut endpoint_b) = tokio::io::duplex(MAX_BUF_SIZE_DUPLEX);
        let (server, client) = tokio::io::split(endpoint_a);
        let (send_stream_tx, mut send_stream_rx) = mpsc::channel(TEST_CHANNEL_BUFFER);
        let (recv_stream_tx, _recv_stream_rx) = mpsc::channel(TEST_CHANNEL_BUFFER);
        let heartbeat_config = SocketHeartBeatConfig::new();

        let task = tokio::spawn(async move {
            stream_data_read_write(
                server,
                client,
                &mut send_stream_rx,
                &recv_stream_tx,
                &heartbeat_config,
            )
            .await
        });

        let payload = b"Hello";
        send_stream_tx
            .send(MessageType::Data(Arc::new(*payload)))
            .await
            .map_err(|e| ZmqError::SendError(e.to_string()))?;

        let mut header = [0_u8; HEADER_LEN];
        endpoint_b
            .read_exact(&mut header[..HEADER_LEN])
            .await
            .map_err(|e| ZmqError::SocketTypeError(e.to_string()))?;
        let payload_size = usize::try_from(u64::from_be_bytes(header))
            .map_err(|e| ZmqError::ConversionError(e.to_string()))?;
        let mut buf = [0_u8; MAX_PAYLOAD_SIZE];
        endpoint_b
            .read_exact(&mut buf[..payload_size])
            .await
            .map_err(|e| ZmqError::SocketTypeError(e.to_string()))?;
        assert_eq!(&buf[..payload_size], payload);

        drop(send_stream_tx);

        task.await
            .map_err(|e| ZmqError::JoinHandleError(e.to_string()))??;

        Ok(())
    }
}
