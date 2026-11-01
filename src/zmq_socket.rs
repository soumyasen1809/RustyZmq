use crate::socket_types::{address::SocketAddrType, stream::StreamType};
use std::marker::PhantomData;

#[derive(Debug)]
pub struct ZmqSocket<Operation> {
    stream: StreamType,
    socket_addr: SocketAddrType,
    _operation: PhantomData<Operation>,
}

impl<Operation> ZmqSocket<Operation> {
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
        operations::all_operations::Push,
        test_utils::{get_tcp_listener_with_local_address, get_temp_path},
        zmq_bind::zmq_bind,
        zmq_connect::zmq_connect,
        zmq_error::ZmqError,
    };

    #[test]
    fn send_receive_tcp() -> Result<(), ZmqError> {
        init_logging();

        let (listener, addr) = get_tcp_listener_with_local_address::<Push>()?;
        let mut client_sock = zmq_connect(&addr)?;
        log::debug!("Client Socket: {client_sock:#?}");
        assert!(addr.contains(&client_sock.socket_addr().address()?));

        let mut server_sock = listener.zmq_accept()?;
        log::debug!("Server Socket: {server_sock:#?}");
        let request = b"Ping";
        server_sock.zmq_send(b"Ping")?;

        let mut buf = [0_u8; 1024];
        let bytes_written = client_sock.zmq_receive(&mut buf)?;
        let response = buf[..bytes_written].to_vec();
        log::debug!("Received buffer: {:#?}", response);
        assert_eq!(response, request);

        Ok(())
    }

    #[test]
    fn send_receive_ipc() -> Result<(), ZmqError> {
        init_logging();

        let (_temp_dir, temp_path) = get_temp_path()?;

        let listener = zmq_bind::<Push>(&temp_path)?;
        log::debug!("Listener: {listener:#?}");

        let mut client_sock = zmq_connect(&temp_path)?;
        log::debug!("Client Socket: {client_sock:#?}");
        assert!(temp_path.contains(&client_sock.socket_addr().address()?));

        let mut server_sock = listener.zmq_accept()?;
        log::debug!("Server Socket: {server_sock:#?}");
        let request = b"Ping";
        server_sock.zmq_send(b"Ping")?;

        let mut buf = [0_u8; 1024];
        let bytes_written = client_sock.zmq_receive(&mut buf)?;
        let response = buf[..bytes_written].to_vec();
        log::debug!("Received buffer: {:#?}", response);
        assert_eq!(response, request);

        Ok(())
    }
}
