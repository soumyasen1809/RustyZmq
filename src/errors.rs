use thiserror::Error;

#[derive(Error, Debug)]
pub enum ZmqError {
    #[error(transparent)]
    BindError(#[from] tokio::io::Error),

    #[error("Unable to convert with reason: {0:#?}")]
    ConversionError(String),

    #[error("Found socket type {0:#?} instead of IPC/TCP")]
    SocketTypeError(String),
}
