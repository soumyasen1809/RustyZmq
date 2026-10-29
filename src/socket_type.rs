use std::{
    net::{TcpListener, TcpStream},
    os::unix::net::{UnixListener, UnixStream},
};

#[derive(Debug)]
pub enum ListenerType {
    UnixIpcListener(UnixListener),
    TcpListener(TcpListener),
}

#[derive(Debug)]
pub enum StreamType {
    UnixStream(UnixStream),
    TcpStream(TcpStream),
}
