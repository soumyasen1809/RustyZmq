use crate::{parse::parse_address, socket_types::listener::ListenerType, zmq_error::ZmqError};

/// Usage: `socket.bind("tcp://0.0.0.0:5555")`
/// or `ipc:///tmp/my-service.sock`
pub async fn zmq_bind<Operation: Send + Sync>(
    address: &impl AsRef<str>,
) -> Result<ListenerType, ZmqError> {
    let comm_typ = parse_address::<Operation>(address)?;
    let listener = comm_typ.bind().await?;

    tracing::debug!(
        "[ZMQ BIND]: listener: {listener:#?} bound to address: {:#?}",
        address.as_ref()
    );

    Ok(listener)
}

pub async fn zmq_unbind<Operation: Send + Sync>(address: &impl AsRef<str>) -> Result<(), ZmqError> {
    let comm_typ = parse_address::<Operation>(address)?;
    comm_typ.unbind().await
}
