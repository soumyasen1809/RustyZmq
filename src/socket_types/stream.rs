use tokio::io::{AsyncRead, AsyncWrite};
#[derive(Debug)]
pub enum StreamType {
    UnixStream(tokio::net::UnixStream),
    TcpStream(tokio::net::TcpStream),
}

#[derive(Debug)]
pub(crate) enum ReaderStreamType {
    UnixReaderStream(tokio::net::unix::OwnedReadHalf),
    TCPReaderStream(tokio::net::tcp::OwnedReadHalf),
}

impl AsyncRead for ReaderStreamType {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::TCPReaderStream(r) => std::pin::Pin::new(r).poll_read(cx, buf),
            Self::UnixReaderStream(r) => std::pin::Pin::new(r).poll_read(cx, buf),
        }
    }
}

#[derive(Debug)]
pub(crate) enum WriterStreamType {
    UnixWriterStream(tokio::net::unix::OwnedWriteHalf),
    TCPWriterStream(tokio::net::tcp::OwnedWriteHalf),
}

impl AsyncWrite for WriterStreamType {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::TCPWriterStream(w) => std::pin::Pin::new(w).poll_write(cx, buf),
            Self::UnixWriterStream(w) => std::pin::Pin::new(w).poll_write(cx, buf),
        }
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::TCPWriterStream(w) => std::pin::Pin::new(w).poll_flush(cx),
            Self::UnixWriterStream(w) => std::pin::Pin::new(w).poll_flush(cx),
        }
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::TCPWriterStream(w) => std::pin::Pin::new(w).poll_shutdown(cx),
            Self::UnixWriterStream(w) => std::pin::Pin::new(w).poll_shutdown(cx),
        }
    }
}

impl StreamType {
    pub(crate) fn split(self) -> (ReaderStreamType, WriterStreamType) {
        match self {
            Self::TcpStream(tcp) => {
                let (r_half, w_half) = tcp.into_split();
                (
                    ReaderStreamType::TCPReaderStream(r_half),
                    WriterStreamType::TCPWriterStream(w_half),
                )
            }
            Self::UnixStream(unix) => {
                let (r_half, w_half) = unix.into_split();
                (
                    ReaderStreamType::UnixReaderStream(r_half),
                    WriterStreamType::UnixWriterStream(w_half),
                )
            }
        }
    }
}
