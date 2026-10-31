use crate::{parse::parse_address, socket_types::listener::ListenerType, zmq_error::ZmqError};

/// Usage: `socket.bind("tcp://0.0.0.0:5555")`
/// or `ipc:///tmp/my-service.sock`
pub fn zmq_bind(address: &impl AsRef<str>) -> Result<ListenerType, ZmqError> {
    let comm_typ = parse_address(address)?;
    let listener = comm_typ.bind()?;

    log::debug!(
        "[ZMQ BIND]: listener: {listener:#?} bound to address: {:#?}",
        address.as_ref()
    );

    Ok(listener)
}

pub fn zmq_unbind(address: &impl AsRef<str>) -> Result<(), ZmqError> {
    let comm_typ = parse_address(address)?;
    comm_typ.unbind()
}
