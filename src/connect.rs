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
    use crate::{bind::zmq_bind, diagnostics::init_logging, socket_type::ListenerType};

    const TCP_ADDR: &str = "tcp://127.0.0.1:8080";
    const IPC_ADDR: &str = "ipc:///tmp/unix_stream_test.sock";

    #[test]
    fn connect_tcp_address() -> Result<(), ZmqError> {
        init_logging();

        // Server
        let listener_type = zmq_bind(&TCP_ADDR)?;

        // Client
        let _ = zmq_connect(&TCP_ADDR)?;

        match listener_type {
            ListenerType::TcpListener(tcp_list) => {
                let (_tcp_stream, _sock_addr) = tcp_list
                    .accept()
                    .map_err(|e| ZmqError::AcceptError(e.to_string()))?;
            }
            _ => {
                return Err(ZmqError::SocketTypeError(
                    "Expected TCP Listener, found IPC".to_string(),
                ));
            }
        }

        Ok(())
    }

    #[test]
    fn connect_ipc_address() -> Result<(), ZmqError> {
        init_logging();

        // Server
        let listener_type = zmq_bind(&IPC_ADDR)?;

        // Client
        let _ = zmq_connect(&IPC_ADDR)?;

        match listener_type {
            ListenerType::UnixIpcListener(ipc_list) => {
                let (_unix_stream, _sock_addr) = ipc_list
                    .accept()
                    .map_err(|e| ZmqError::AcceptError(e.to_string()))?;
            }
            _ => {
                return Err(ZmqError::SocketTypeError(
                    "Expected IPC Listener, found TCP".to_string(),
                ));
            }
        }

        Ok(())
    }
}
