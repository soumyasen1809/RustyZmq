use crate::socket_types::{address::SocketAddrType, stream::StreamType};
use std::marker::PhantomData;

#[derive(Debug)]
pub struct ZmqSocket<Operation> {
    stream: StreamType,
    socket_addr: SocketAddrType,
    _operation: PhantomData<Operation>,
}

impl<Operation: Send + Sync> ZmqSocket<Operation> {
    pub fn new(stream: StreamType, socket_addr: SocketAddrType) -> Self {
        Self {
            stream,
            socket_addr,
            _operation: PhantomData,
        }
    }

    pub fn stream_mut(&mut self) -> &mut StreamType {
        &mut self.stream
    }

    pub fn socket_addr(&self) -> &SocketAddrType {
        &self.socket_addr
    }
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
        let request = "Ping";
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
        let request = "Ping";
        point_server_sock.zmq_send(request.as_bytes()).await?;

        let mut buf = [0_u8; 1024];
        let bytes_written = point_client_sock.zmq_receive(&mut buf).await?;
        let response = buf[..bytes_written].to_vec();
        tracing::debug!("Received buffer: {:#?}", response);
        assert_eq!(response, request.as_bytes());

        Ok(())
    }
}
