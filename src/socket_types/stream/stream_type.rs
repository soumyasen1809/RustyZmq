use crate::{
    operations::zmq_message_comm::MessageType,
    socket_types::{
        socket_heartbeat_config::SocketHeartBeatConfig,
        stream::read_write_stream::stream_data_read_write,
    },
    zmq_error::ZmqError,
};
use std::sync::Arc;
#[cfg(feature = "fake_comm")]
use tokio::io::{DuplexStream, ReadHalf, WriteHalf};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::mpsc,
};

#[allow(clippy::enum_variant_names)]
#[derive(Debug)]
pub enum StreamType {
    UnixStream(tokio::net::UnixStream),
    TcpStream(tokio::net::TcpStream),

    #[cfg(feature = "tls")]
    TlsTcpStream(tokio_native_tls::TlsStream<tokio::net::TcpStream>),
    #[cfg(feature = "tls")]
    TlsUnixStream(tokio_native_tls::TlsStream<tokio::net::UnixStream>),

    #[cfg(feature = "fake_comm")]
    FakeCommStream(DuplexStream),
}

#[allow(clippy::enum_variant_names)]
#[derive(Debug)]
pub(crate) enum ReaderStreamType {
    UnixReaderStream(tokio::net::unix::OwnedReadHalf),
    TCPReaderStream(tokio::net::tcp::OwnedReadHalf),

    #[cfg(feature = "tls")]
    TlsTcpReaderStream(tokio::io::ReadHalf<tokio_native_tls::TlsStream<tokio::net::TcpStream>>),
    #[cfg(feature = "tls")]
    TlsUnixReaderStream(tokio::io::ReadHalf<tokio_native_tls::TlsStream<tokio::net::UnixStream>>),

    #[cfg(feature = "fake_comm")]
    FakeCommReaderStream(ReadHalf<DuplexStream>),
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

            #[cfg(feature = "tls")]
            Self::TlsTcpReaderStream(r) => std::pin::Pin::new(r).poll_read(cx, buf),
            #[cfg(feature = "tls")]
            Self::TlsUnixReaderStream(r) => std::pin::Pin::new(r).poll_read(cx, buf),

            #[cfg(feature = "fake_comm")]
            Self::FakeCommReaderStream(r) => std::pin::Pin::new(r).poll_read(cx, buf),
        }
    }
}

#[allow(clippy::enum_variant_names)]
#[derive(Debug)]
pub(crate) enum WriterStreamType {
    UnixWriterStream(tokio::net::unix::OwnedWriteHalf),
    TCPWriterStream(tokio::net::tcp::OwnedWriteHalf),

    #[cfg(feature = "tls")]
    TlsTcpWriterStream(tokio::io::WriteHalf<tokio_native_tls::TlsStream<tokio::net::TcpStream>>),
    #[cfg(feature = "tls")]
    TlsUnixWriterStream(tokio::io::WriteHalf<tokio_native_tls::TlsStream<tokio::net::UnixStream>>),

    #[cfg(feature = "fake_comm")]
    FakeCommWriterStream(WriteHalf<DuplexStream>),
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

            #[cfg(feature = "tls")]
            Self::TlsTcpWriterStream(w) => std::pin::Pin::new(w).poll_write(cx, buf),
            #[cfg(feature = "tls")]
            Self::TlsUnixWriterStream(w) => std::pin::Pin::new(w).poll_write(cx, buf),

            #[cfg(feature = "fake_comm")]
            Self::FakeCommWriterStream(w) => std::pin::Pin::new(w).poll_write(cx, buf),
        }
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::TCPWriterStream(w) => std::pin::Pin::new(w).poll_flush(cx),
            Self::UnixWriterStream(w) => std::pin::Pin::new(w).poll_flush(cx),

            #[cfg(feature = "tls")]
            Self::TlsTcpWriterStream(w) => std::pin::Pin::new(w).poll_flush(cx),
            #[cfg(feature = "tls")]
            Self::TlsUnixWriterStream(w) => std::pin::Pin::new(w).poll_flush(cx),

            #[cfg(feature = "fake_comm")]
            Self::FakeCommWriterStream(w) => std::pin::Pin::new(w).poll_flush(cx),
        }
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::TCPWriterStream(w) => std::pin::Pin::new(w).poll_shutdown(cx),
            Self::UnixWriterStream(w) => std::pin::Pin::new(w).poll_shutdown(cx),

            #[cfg(feature = "tls")]
            Self::TlsTcpWriterStream(w) => std::pin::Pin::new(w).poll_shutdown(cx),
            #[cfg(feature = "tls")]
            Self::TlsUnixWriterStream(w) => std::pin::Pin::new(w).poll_shutdown(cx),

            #[cfg(feature = "fake_comm")]
            Self::FakeCommWriterStream(w) => std::pin::Pin::new(w).poll_shutdown(cx),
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

            #[cfg(feature = "tls")]
            Self::TlsTcpStream(tcp) => {
                let (r_half, w_half) = tokio::io::split(tcp);
                (
                    ReaderStreamType::TlsTcpReaderStream(r_half),
                    WriterStreamType::TlsTcpWriterStream(w_half),
                )
            }
            #[cfg(feature = "tls")]
            Self::TlsUnixStream(unix) => {
                let (r_half, w_half) = tokio::io::split(unix);
                (
                    ReaderStreamType::TlsUnixReaderStream(r_half),
                    WriterStreamType::TlsUnixWriterStream(w_half),
                )
            }

            #[cfg(feature = "fake_comm")]
            Self::FakeCommStream(fake_stream) => {
                let (r_half, w_half) = tokio::io::split(fake_stream);
                (
                    ReaderStreamType::FakeCommReaderStream(r_half),
                    WriterStreamType::FakeCommWriterStream(w_half),
                )
            }
        }
    }

    // Takes ownership of self
    pub(crate) async fn handle_stream_data(
        self,
        send_stream_rx: &mut mpsc::Receiver<MessageType>,
        recv_stream_tx: &mpsc::Sender<Arc<[u8]>>,
        heartbeat_config: &SocketHeartBeatConfig,
    ) -> Result<(), ZmqError> {
        let (read_stream, write_steam) = self.split();
        stream_data_read_write(
            read_stream,
            write_steam,
            send_stream_rx,
            recv_stream_tx,
            heartbeat_config,
        )
        .await
    }
}
