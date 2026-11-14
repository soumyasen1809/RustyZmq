use std::time::Duration;

#[derive(Debug, Default, Clone)]
pub(crate) struct SocketTimeout {
    send_timeout: Option<Duration>,
    receive_timeout: Option<Duration>,
}

impl SocketTimeout {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn send_timeout(&self) -> Option<Duration> {
        self.send_timeout
    }

    pub(crate) fn receive_timeout(&self) -> Option<Duration> {
        self.receive_timeout
    }

    pub(crate) fn set_send_timeout(&mut self, timeout: Duration) {
        self.send_timeout = Some(timeout)
    }

    pub(crate) fn set_receive_timeout(&mut self, timeout: Duration) {
        self.receive_timeout = Some(timeout)
    }
}
