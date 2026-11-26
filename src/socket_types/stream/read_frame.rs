use crate::{operations::zmq_message_comm::MessageType, zmq_error::ZmqError};
use std::{array::TryFromSliceError, sync::Arc};
use tokio::io::{AsyncRead, AsyncReadExt};

const HEADER_LEN: usize = 8;
const BUFFER_CAPACITY: usize = 1024;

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
