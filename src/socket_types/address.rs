use crate::zmq_error::ZmqError;

#[derive(Debug)]
pub enum SocketAddrType {
    UnixSockAddr(std::os::unix::net::SocketAddr),
    TcpSockAddr(std::net::SocketAddr),
    #[cfg(feature = "fake_comm")]
    FakeCommAddr(String),
}

impl SocketAddrType {
    pub fn address(&self) -> Result<String, ZmqError> {
        match self {
            Self::TcpSockAddr(tcp_ad) => Ok(tcp_ad.to_string()),
            Self::UnixSockAddr(unix_ad) => {
                let path = unix_ad.as_pathname().ok_or(ZmqError::SocketTypeError(
                    "Socket Address not found".to_string(),
                ))?;
                let path = path.to_str().ok_or(ZmqError::ConversionError(
                    "Unable to convert Path to string".to_string(),
                ))?;
                Ok(path.to_string())
            }
            #[cfg(feature = "fake_comm")]
            Self::FakeCommAddr(fake_addr) => Ok(fake_addr.to_string()),
        }
    }
}
