use crate::{parse::parse_address, socket_types::listener::ListenerType, zmq_error::ZmqError};
use std::sync::Arc;

/// Usage: `socket.bind("tcp://0.0.0.0:5555")`
/// or `ipc:///tmp/my-service.sock`
pub async fn zmq_bind(address: &impl AsRef<str>) -> Result<Arc<ListenerType>, ZmqError> {
    let comm_typ = parse_address(address)?;
    let listener = comm_typ.bind().await?;

    tracing::debug!(
        "[ZMQ BIND]: listener: {listener:#?} bound to address: {:#?}",
        address.as_ref()
    );

    Ok(Arc::new(listener))
}

pub async fn zmq_unbind(listener: Arc<ListenerType>) -> Result<(), ZmqError> {
    // Returns the inner value, if the Arc has exactly **one** strong reference.
    let listener = Arc::try_unwrap(listener)
        .map_err(|e| ZmqError::BindError(format!("Unable to unbind listener {e:#?}")))?;
    listener.unbind().await
}
