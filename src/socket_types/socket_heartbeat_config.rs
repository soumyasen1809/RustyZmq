use std::time::Duration;

const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(2);
const DEFAULT_HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(4);
const DEFAULT_RECONNECTION_BACKOFF: Duration = Duration::from_secs(3);
const DEFAULT_HEARTBEAT_SKIP_CUTOFF: u32 = 5;

#[derive(Debug, Clone)]
pub struct SocketHeartBeatConfig {
    heartbeat_interval: Duration,
    heartbeat_timeout: Duration,
    reconnection_backoff: Duration,
    heartbeat_skip_cutoff: u32,
}

impl SocketHeartBeatConfig {
    pub fn new() -> Self {
        Self {
            ..Default::default()
        }
    }

    pub fn set_heartbeat_interval(&mut self, heartbeat_interval: Duration) {
        self.heartbeat_interval = heartbeat_interval
    }

    pub fn set_heartbeat_timeout(&mut self, heartbeat_timeout: Duration) {
        self.heartbeat_timeout = heartbeat_timeout
    }

    pub fn set_reconnection_backoff(&mut self, reconnection_backoff: Duration) {
        self.reconnection_backoff = reconnection_backoff
    }

    pub fn set_heartbeat_skip_cutoff(&mut self, heartbeat_skip_cutoff: u32) {
        self.heartbeat_skip_cutoff = heartbeat_skip_cutoff
    }

    pub(crate) fn heartbeat_interval(&self) -> Duration {
        self.heartbeat_interval
    }

    pub(crate) fn heartbeat_timeout(&self) -> Duration {
        self.heartbeat_timeout
    }

    pub(crate) fn reconnection_backoff(&self) -> Duration {
        self.reconnection_backoff
    }

    pub(crate) fn heartbeat_skip_cutoff(&self) -> u32 {
        self.heartbeat_skip_cutoff
    }
}

impl Default for SocketHeartBeatConfig {
    fn default() -> Self {
        Self {
            heartbeat_interval: DEFAULT_HEARTBEAT_INTERVAL,
            heartbeat_timeout: DEFAULT_HEARTBEAT_TIMEOUT,
            reconnection_backoff: DEFAULT_RECONNECTION_BACKOFF,
            heartbeat_skip_cutoff: DEFAULT_HEARTBEAT_SKIP_CUTOFF,
        }
    }
}
