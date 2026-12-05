pub(crate) mod sock_types;

#[cfg(feature = "tls")]
pub(crate) mod test_tls;

mod generator;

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
            .with_max_level(LevelFilter::INFO)
            .with_level(true)
            .with_test_writer()
            .with_file(true)
            .with_thread_ids(true)
            .with_line_number(true)
            .try_init()
    }
}
