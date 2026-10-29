use std::{fmt::Debug, net::TcpListener, os::unix::net::UnixListener};

#[derive(Debug)]
pub(crate) enum ListenerType {
    UnixIpcListener(UnixListener),
    TcpListener(TcpListener),
}
