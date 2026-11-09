use crate::{
    communication_types::{comm_trait::CommunicationTrait, ipc::Ipc, tcp::Tcp},
    zmq_error::ZmqError,
};

pub(crate) fn parse_address<Operation: Send + Sync>(
    address: &impl AsRef<str>,
) -> Result<Box<dyn CommunicationTrait<Operation>>, ZmqError> {
    if let Some((comm_type, addr)) = address.as_ref().split_once("://") {
        let comm_type: Result<Box<dyn CommunicationTrait<Operation>>, ZmqError> = match comm_type {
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
    use crate::{
        diagnostics::init_logging,
        operations::zmq_operations::{Pull, Push},
    };

    const TCP_ADDR: &str = "tcp://127.0.0.1:8080";
    const IPC_ADDR: &str = "ipc:///tmp/unix_parse_test.sock";

    #[test]
    fn parse_tcp_address() -> Result<(), ZmqError> {
        init_logging();
        let parsed_addr = parse_address::<Push>(&TCP_ADDR)?;
        tracing::debug!("parsed address {parsed_addr:#?}");

        assert!(TCP_ADDR.contains(parsed_addr.address()?));
        Ok(())
    }

    #[test]
    fn parse_ipc_address() -> Result<(), ZmqError> {
        init_logging();
        let parsed_addr = parse_address::<Pull>(&IPC_ADDR)?;
        tracing::debug!("parsed address {parsed_addr:#?}");

        assert!(IPC_ADDR.contains(parsed_addr.address()?));
        Ok(())
    }
}
