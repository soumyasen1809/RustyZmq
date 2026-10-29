use crate::{
    communication_types::{comm_trait::CommunicationTrait, ipc::Ipc, tcp::Tcp},
    errors::ZmqError,
};

/// Usage: `socket.bind("tcp://0.0.0.0:5555")`
pub fn zmq_bind(address: &impl AsRef<str>) -> Result<(), ZmqError> {
    let comm_typ = parse_address(address)?;
    let listener = comm_typ.bind()?;

    log::debug!(
        "listener: {listener:#?} bound to address: {:#?}",
        address.as_ref()
    );

    Ok(())
}

fn parse_address(address: &impl AsRef<str>) -> Result<Box<dyn CommunicationTrait>, ZmqError> {
    if let Some((comm_type, addr)) = address.as_ref().split_once("://") {
        let comm_type: Result<Box<dyn CommunicationTrait>, ZmqError> = match comm_type {
            "ipc" => Ok(Box::new(Ipc::new(addr.to_string())?)),
            "tcp" => Ok(Box::new(Tcp::new(addr.to_string()))),
            e => Err(ZmqError::SocketTypeError(e.to_string())),
        };
        return comm_type;
    }
    Err(ZmqError::SocketTypeError("None".to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::diagnostics::init_logging;

    const TCP_ADDR: &str = "tcp://127.0.0.1:8080";
    const IPC_ADDR: &str = "ipc:///tmp/unix_stream_test.sock";

    #[test]
    fn parse_tcp_address() -> Result<(), ZmqError> {
        init_logging();
        let parsed_addr = parse_address(&TCP_ADDR)?;
        log::debug!("parsed address {parsed_addr:#?}");
        Ok(())
    }

    #[test]
    fn parse_ipc_address() -> Result<(), ZmqError> {
        init_logging();
        let parsed_addr = parse_address(&IPC_ADDR)?;
        log::debug!("parsed address {parsed_addr:#?}");
        Ok(())
    }
}
