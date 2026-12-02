//! Utilities Related to Case-centric Event Data
pub(crate) mod activity_log;
pub mod activity_projection;
#[cfg(feature = "log-splitting")]
pub mod event_log_splitter;
pub mod partial_orders;
