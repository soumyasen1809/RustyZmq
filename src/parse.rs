#[cfg(feature = "fake_comm")]
use crate::communication_types::comm_trait::FakeCommProcess;
use crate::{
    communication_types::{comm_trait::CommunicationTrait, ipc::Ipc, tcp::Tcp},
    zmq_error::ZmqError,
};

pub(crate) fn parse_address(
    address: &impl AsRef<str>,
) -> Result<Box<dyn CommunicationTrait>, ZmqError> {
    #[cfg(feature = "fake_comm")]
    {
        let comm_type: Result<Box<dyn CommunicationTrait>, ZmqError> =
            Ok(Box::new(FakeCommProcess::new(address.as_ref().to_string())));
        return comm_type;
    }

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
    const IPC_ADDR: &str = "ipc:///tmp/unix_parse_test.sock";

    #[test]
    fn parse_tcp_address() -> Result<(), ZmqError> {
        init_logging();
        let parsed_addr = parse_address(&TCP_ADDR)?;
        tracing::debug!("parsed address {parsed_addr:#?}");

        assert!(TCP_ADDR.contains(parsed_addr.address()?));
        Ok(())
    }

    #[test]
    fn parse_ipc_address() -> Result<(), ZmqError> {
        init_logging();
        let parsed_addr = parse_address(&IPC_ADDR)?;
        tracing::debug!("parsed address {parsed_addr:#?}");

        assert!(IPC_ADDR.contains(parsed_addr.address()?));
        Ok(())
    }
}
