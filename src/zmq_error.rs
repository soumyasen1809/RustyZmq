use thiserror::Error;

#[derive(Error, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ZmqError {
    #[error("Unable to bind: {0:#?}")]
    BindError(String),

    #[error("Unable to connect: {0:#?}")]
    ConnectError(String),

    #[error("Unable to accept connection: {0:#?}")]
    AcceptError(String),

    #[error("Unable to send message: {0:#?}")]
    SendError(String),

    #[error("Unable to receive message: {0:#?}")]
    ReceiveError(String),

    #[error("Unable to subscribe topic: {0:#?}")]
    SubscriberError(String),

    #[error("Unable to send response back: {0:#?}")]
    ResponseError(String),

    #[error("Unable to send push msg back: {0:#?}")]
    PushError(String),

    #[error("Unable to convert with reason: {0:#?}")]
    ConversionError(String),

    #[error("Found socket type {0:#?} instead of IPC/TCP")]
    SocketTypeError(String),

    #[error("Timeout detected with Duration: {0:#?}")]
    Timeout(std::time::Duration),

    #[error("Heartbeat error received with reason: {0:#?}")]
    HeartbeatError(String),

    #[error("HeartBeat PONG not received within {0:#?}")]
    HeartBeatRetryFinished(std::time::Duration),

    #[error("Unable to join tokio handle: {0:#?}")]
    JoinHandleError(String),

    #[error("Unable to secure with TLS: {0:#?}")]
    TlsError(String),

    #[error("Error in collecting metrics: {0:#?}")]
    MetricsError(String),

    #[error("TempDir error: {0:#?}")]
    TempDirError(String),
}
