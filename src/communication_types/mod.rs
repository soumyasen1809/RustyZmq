pub(crate) mod comm_trait;
pub(crate) mod ipc;
pub(crate) mod tcp;

#[cfg(feature = "fake_comm")]
pub mod fake_comm;
