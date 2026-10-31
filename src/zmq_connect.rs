use crate::{parse::parse_address, zmq_error::ZmqError, zmq_socket::ZmqSocket};

pub fn zmq_connect(address: &impl AsRef<str>) -> Result<ZmqSocket, ZmqError> {
    let comm_typ = parse_address(address)?;
    let stream = comm_typ.connect()?;

    log::debug!(
        "[ZMQ CONNECT]: stream: {stream:#?} connected to address: {:#?}",
        address.as_ref()
    );

    Ok(stream)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{diagnostics::init_logging, test_utils::get_temp_path, zmq_bind::zmq_bind};

    #[test]
    fn connect_tcp_address() -> Result<(), ZmqError> {
        init_logging();

        Ok(())
    }

    #[test]
    fn connect_ipc_address() -> Result<(), ZmqError> {
        init_logging();

        let (_temp_dir, temp_path) = get_temp_path()?;

        let listener = zmq_bind(&temp_path)?;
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
