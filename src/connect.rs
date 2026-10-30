use crate::{errors::ZmqError, parse::parse_address, socket_type::StreamType};

pub fn zmq_connect(address: &impl AsRef<str>) -> Result<StreamType, ZmqError> {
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
    use crate::{bind::zmq_bind, diagnostics::init_logging};

    const TCP_ADDR: &str = "tcp://127.0.0.1:8080";
    const IPC_ADDR: &str = "ipc:///tmp/unix_stream_test.sock";

    #[test]
    fn connect_tcp_address() -> Result<(), ZmqError> {
        init_logging();

        // Server
        let listener_type = zmq_bind(&TCP_ADDR)?;

        // Client
        let _ = zmq_connect(&TCP_ADDR)?;

        let zmq_sock = listener_type.accept()?;
        log::debug!("[ZMQ SOCKET] : {zmq_sock:#?}");

        Ok(())
    }

    #[test]
    fn connect_ipc_address() -> Result<(), ZmqError> {
        init_logging();

        // Server
        let listener_type = zmq_bind(&IPC_ADDR)?;

        // Client
        let _ = zmq_connect(&IPC_ADDR)?;

        let zmq_sock = listener_type.accept()?;
        log::debug!("[ZMQ SOCKET] : {zmq_sock:#?}");

        Ok(())
    }
}
