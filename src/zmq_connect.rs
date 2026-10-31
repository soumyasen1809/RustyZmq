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
    use crate::diagnostics::init_logging;

    #[test]
    fn connect_tcp_address() -> Result<(), ZmqError> {
        init_logging();

        Ok(())
    }

    #[test]
    fn connect_ipc_address() -> Result<(), ZmqError> {
        init_logging();

        Ok(())
    }
}
