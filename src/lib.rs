pub mod bind;
pub mod errors;

pub(crate) mod socket_type;

pub mod diagnostics {
    use tracing::level_filters::LevelFilter;

    pub fn init_logging() {
        tracing_subscriber::FmtSubscriber::builder()
            .with_max_level(LevelFilter::DEBUG)
            .with_level(true)
            .with_test_writer()
            .with_file(true)
            .with_thread_ids(true)
            .with_line_number(true)
            .init();
    }
}
