use crate::zmq_error::ZmqError;
use std::fmt::Write;
use std::sync::OnceLock;
use std::sync::{
    Arc,
    atomic::{AtomicU32, Ordering},
};

static METRICS: OnceLock<Metrics> = OnceLock::new();
pub(crate) fn get_metrics<'metrics>() -> &'metrics Metrics {
    METRICS.get_or_init(Metrics::new)
}

#[derive(Debug, Clone)]
pub(crate) struct Metrics {
    inner: Arc<MetricsInner>,
}

impl Metrics {
    pub(crate) fn new() -> Self {
        Self {
            inner: Arc::new(MetricsInner::new()),
        }
    }

    pub(crate) fn add_connections(&self, val: u32) {
        self.inner.num_connections.fetch_add(val, Ordering::Relaxed);
    }
    pub(crate) fn add_heartbeat_timemout(&self, val: u32) {
        self.inner
            .num_heartbeat_failures
            .fetch_add(val, Ordering::Relaxed);
    }
    pub(crate) fn add_reconnection_attempts(&self, val: u32) {
        self.inner
            .num_reconnection_attempts
            .fetch_add(val, Ordering::Relaxed);
    }

    pub(crate) fn write_metrics_to_prometheus(&self) -> Result<String, ZmqError> {
        let mut output_str = String::new();

        let num_connections = &self.inner.num_connections;
        self.write_gauge_type(
            &mut output_str,
            num_connections,
            "num_connections",
            "Num of connections",
        )?;

        let num_heartbeat_failures = &self.inner.num_heartbeat_failures;
        self.write_counter_type(
            &mut output_str,
            num_heartbeat_failures,
            "num_heartbeat_failures",
            "Num of Heartbeat timouts",
        )?;

        let num_reconnection_attempts = &self.inner.num_reconnection_attempts;
        self.write_counter_type(
            &mut output_str,
            num_reconnection_attempts,
            "num_reconnection_attempts",
            "Num of reconnection attempts",
        )?;

        Ok(output_str)
    }

    /// https://prometheus.io/docs/specs/om/open_metrics_spec_2_0/
    ///
    /// Example:
    /// ```txt
    /// # TYPE "process.cpu.seconds" counter
    /// # UNIT "process.cpu.seconds" seconds
    /// # HELP "process.cpu.seconds" Total user and system CPU time spent in seconds.
    /// {"process.cpu.seconds","node.name"="my_node"} 4.20072246e+06
    /// ```
    fn write_counter_type(
        &self,
        output: &mut String,
        counter_val: &AtomicU32,
        counter_name: &str,
        counter_help: &str,
    ) -> Result<(), ZmqError> {
        let value = counter_val.load(Ordering::Relaxed);
        writeln!(output, "# TYPE {counter_name} counter")
            .map_err(|e| ZmqError::MetricsError(e.to_string()))?;
        writeln!(output, "# HELP {counter_name} {counter_help}")
            .map_err(|e| ZmqError::MetricsError(e.to_string()))?;
        writeln!(output, "{counter_name} {value}")
            .map_err(|e| ZmqError::MetricsError(e.to_string()))?;

        Ok(())
    }

    fn write_gauge_type(
        &self,
        output: &mut String,
        gauge_val: &AtomicU32,
        gauge_name: &str,
        gauge_help: &str,
    ) -> Result<(), ZmqError> {
        let value = gauge_val.load(Ordering::Relaxed);
        writeln!(output, "# TYPE {gauge_name} gauge")
            .map_err(|e| ZmqError::MetricsError(e.to_string()))?;
        writeln!(output, "# HELP {gauge_name} {gauge_help}")
            .map_err(|e| ZmqError::MetricsError(e.to_string()))?;
        writeln!(output, "{gauge_name} {value}")
            .map_err(|e| ZmqError::MetricsError(e.to_string()))?;

        Ok(())
    }
}

#[derive(Debug, Default)]
struct MetricsInner {
    num_connections: AtomicU32,
    num_heartbeat_failures: AtomicU32,
    num_reconnection_attempts: AtomicU32,
}

impl MetricsInner {
    fn new() -> Self {
        Self {
            ..Default::default()
        }
    }
}
