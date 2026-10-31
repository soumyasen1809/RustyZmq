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
    use crate::{diagnostics::init_logging, zmq_bind::zmq_bind};

    const TCP_ADDR: &str = "tcp://127.0.0.1:8080";
    const IPC_ADDR: &str = "ipc:///tmp/unix_stream_test.sock";

    #[test]
    fn connect_tcp_address() -> Result<(), ZmqError> {
        init_logging();

        // Server
        let listener_type = zmq_bind(&TCP_ADDR)?;

        // Client
        let zmq_sock_client = zmq_connect(&TCP_ADDR)?;
        log::debug!("[ZMQ SOCKET] : {zmq_sock_client:#?}");
        assert!(TCP_ADDR.contains(&zmq_sock_client.socket_addr().address()?));

        let zmq_sock_server = listener_type.zmq_accept()?;
        log::debug!("[ZMQ SOCKET] : {zmq_sock_server:#?}");

        Ok(())
    }

    #[test]
    fn connect_ipc_address() -> Result<(), ZmqError> {
        init_logging();

        // Server
        let listener_type = zmq_bind(&IPC_ADDR)?;

        // Client
        let zmq_sock_client = zmq_connect(&IPC_ADDR)?;
        log::debug!("[ZMQ SOCKET] : {zmq_sock_client:#?}");
        assert!(IPC_ADDR.contains(&zmq_sock_client.socket_addr().address()?));

        let zmq_sock_server = listener_type.zmq_accept()?;
        log::debug!("[ZMQ SOCKET] : {zmq_sock_server:#?}");

        Ok(())
    }
}
