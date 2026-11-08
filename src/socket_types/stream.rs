#[derive(Debug)]
pub enum StreamType {
    UnixStream(tokio::net::UnixStream),
    TcpStream(tokio::net::TcpStream),
}
