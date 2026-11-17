use crate::{
    socket_types::{address::SocketAddrType, socket_timeout::SocketTimeout, stream::StreamType},
    zmq_error::ZmqError,
};
use std::{marker::PhantomData, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    sync::mpsc,
};

pub(crate) enum MessageType {
    HeartBeatPing,
    HeartBeatPong,
    Data(Arc<[u8]>),
}

#[derive(Debug)]
pub struct ZmqSocket<Operation> {
    send_stream_tx: mpsc::Sender<MessageType>,
    recv_stream_rx: mpsc::Receiver<Arc<[u8]>>,
    socket_addr: SocketAddrType,
    socket_timeout: SocketTimeout,
    _operation: PhantomData<Operation>,
}

impl<Operation: Send + Sync> ZmqSocket<Operation> {
    pub async fn new(stream: StreamType, socket_addr: SocketAddrType) -> Self {
        // | `send_stream_tx` | `ZmqSocket` | Sends outgoing messages into the channel. |
        // | `send_stream_rx` | Connection task | Receives outgoing messages from the channel. |
        let (send_stream_tx, send_stream_rx) = mpsc::channel(10);

        // | `recv_stream_tx` | Connection task | Sends received application messages into the channel. |
        // | `recv_stream_rx` | `ZmqSocket` | Receives messages from the channel. |
        let (recv_stream_tx, recv_stream_rx) = mpsc::channel(10);

        tokio::spawn(
            async move { handle_stream_data(stream, send_stream_rx, recv_stream_tx).await },
        );

        Self {
            send_stream_tx,
            recv_stream_rx,
            socket_addr,
            socket_timeout: SocketTimeout::new(),
            _operation: PhantomData,
        }
    }

    pub fn socket_addr(&self) -> &SocketAddrType {
        &self.socket_addr
    }

    pub fn set_send_timeout(&mut self, timeout: Duration) {
        self.socket_timeout.set_send_timeout(timeout);
    }
    pub fn set_receive_timeout(&mut self, timeout: Duration) {
        self.socket_timeout.set_receive_timeout(timeout);
    }
    pub(crate) fn socket_timeout(&self) -> SocketTimeout {
        self.socket_timeout.clone()
    }

    pub(crate) fn send_stream_tx(&self) -> &mpsc::Sender<MessageType> {
        &self.send_stream_tx
    }
    pub(crate) fn recv_stream_rx(&mut self) -> &mut mpsc::Receiver<Arc<[u8]>> {
        &mut self.recv_stream_rx
    }
}

async fn handle_stream_data(
    stream: StreamType,
    mut send_stream_rx: mpsc::Receiver<MessageType>,
    recv_stream_tx: mpsc::Sender<Arc<[u8]>>,
) -> Result<(), ZmqError> {
    let (mut read_stream, mut write_steam) = stream.split();
    let mut heartbeat_interval = tokio::time::interval(Duration::from_secs(2));
    loop {
        tokio::select! {
            // Application message from send_stream_rx:
            // Write it to the TCP connection.
            recv_data = send_stream_rx.recv() => {
                // Write to TCP
                if let Some(data_bytes) = recv_data {write_message_type_data(data_bytes, &mut write_steam).await?;}
            },

            // Incoming MessageType:
            // PING -> write PONG directly.
            // PONG -> update heartbeat status.
            // DATA -> forward through recv_stream_tx.
            msg = recv_incoming_data(&mut read_stream) => {
                // Check what MessageType is received
                if let Ok(msg) = msg {match msg {
                    MessageType::HeartBeatPing => {
                        write_message_type_data(MessageType::HeartBeatPong, &mut write_steam).await?;
                    },
                    MessageType::HeartBeatPong => {
                        tracing::debug!("Received PONG!");
                    },
                    MessageType::Data(d) => {
                        recv_stream_tx.send(d).await.map_err(|e| ZmqError::SendError(e.to_string()))?;
                    },
                }}
            },

            // Heartbeat tick - Write PING directly.
            _ = heartbeat_interval.tick() => {
                // Write to TCP - PING
                write_message_type_data(MessageType::HeartBeatPing, &mut write_steam).await?;
            },
        }
    }
}

async fn write_message_type_data<W>(data: MessageType, writer: &mut W) -> Result<(), ZmqError>
where
    W: AsyncWrite + std::marker::Unpin,
{
    let buf = match data {
        MessageType::Data(d) => d.to_vec(),
        MessageType::HeartBeatPing => b"Ping".to_vec(),
        MessageType::HeartBeatPong => b"Pong".to_vec(),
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
        "Ping" => MessageType::HeartBeatPing,
        "Pong" => MessageType::HeartBeatPong,
        _ => MessageType::Data(Arc::from(&buf[..header_len])),
    };

    Ok(msg_type)
}

#[cfg(test)]
mod tests {
    use crate::{
        diagnostics::init_logging,
        operations::{
            point_send_receive::{ZmqPointReceiverSocket, ZmqPointSenderSocket},
            zmq_operations::{PointReceive, PointSend},
        },
        test_utils::{get_tcp_listener_with_local_address, get_temp_path},
        zmq_bind::zmq_bind,
        zmq_connect::zmq_connect,
        zmq_error::ZmqError,
    };

    #[tokio::test]
    async fn point_send_receive_tcp() -> Result<(), ZmqError> {
        init_logging();

        let (listener, addr) = get_tcp_listener_with_local_address::<PointSend>().await?;
        let client_sock = zmq_connect::<PointReceive>(&addr).await?;
        tracing::debug!("Client Socket: {client_sock:#?}");
        assert!(addr.contains(&client_sock.socket_addr().address()?));
        let mut point_client_sock = ZmqPointReceiverSocket::new(client_sock);

        let server_sock = listener.zmq_accept::<PointSend>().await?;
        tracing::debug!("Server Socket: {server_sock:#?}");
        let mut point_server_sock = ZmqPointSenderSocket::new(server_sock);
        let request = "Hola";
        point_server_sock.zmq_send(request.as_bytes()).await?;

        let mut buf = [0_u8; 1024];
        let bytes_written = point_client_sock.zmq_receive(&mut buf).await?;
        let response = buf[..bytes_written].to_vec();
        tracing::debug!("Received buffer: {:#?}", response);
        assert_eq!(response, request.as_bytes());

        Ok(())
    }

    #[tokio::test]
    async fn point_send_receive_ipc() -> Result<(), ZmqError> {
        init_logging();

        let (_temp_dir, temp_path) = get_temp_path()?;

        let listener = zmq_bind::<PointSend>(&temp_path).await?;
        tracing::debug!("Listener: {listener:#?}");

        let client_sock = zmq_connect::<PointReceive>(&temp_path).await?;
        tracing::debug!("Client Socket: {client_sock:#?}");
        assert!(temp_path.contains(&client_sock.socket_addr().address()?));
        let mut point_client_sock = ZmqPointReceiverSocket::new(client_sock);

        let server_sock = listener.zmq_accept::<PointSend>().await?;
        tracing::debug!("Server Socket: {server_sock:#?}");
        let mut point_server_sock = ZmqPointSenderSocket::new(server_sock);
        let request = "Hola";
        point_server_sock.zmq_send(request.as_bytes()).await?;

        let mut buf = [0_u8; 1024];
        let bytes_written = point_client_sock.zmq_receive(&mut buf).await?;
        let response = buf[..bytes_written].to_vec();
        tracing::debug!("Received buffer: {:#?}", response);
        assert_eq!(response, request.as_bytes());

        Ok(())
    }
}
