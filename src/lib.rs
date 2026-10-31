pub mod socket_types;
pub mod zmq_bind;
pub mod zmq_connect;
pub mod zmq_error;
pub mod zmq_socket;

pub(crate) mod communication_types;
pub(crate) mod parse;

#[cfg(test)]
pub(crate) mod diagnostics {
    use std::{error::Error, sync::Once};
    use tracing::level_filters::LevelFilter;

    static INIT: Once = Once::new();

    pub(crate) fn init_logging() {
        INIT.call_once(|| {
            if let Err(e) = logging() {
                eprintln!("{e:#?}");
            }
        });
    }

    fn logging() -> Result<(), Box<dyn Error + Send + Sync>> {
        tracing_subscriber::FmtSubscriber::builder()
            .with_max_level(LevelFilter::DEBUG)
            .with_level(true)
            .with_test_writer()
            .with_file(true)
            .with_thread_ids(true)
            .with_line_number(true)
            .try_init()
    }
}
