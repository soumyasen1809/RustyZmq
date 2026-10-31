#[derive(Debug)]
pub enum StreamType {
    UnixStream(std::os::unix::net::UnixStream),
    TcpStream(std::net::TcpStream),
}
