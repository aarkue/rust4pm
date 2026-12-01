//! Partial Orderings of Events
//!
//! In contrast to total ordering, pairs of events can be unordered.
pub(crate) mod from_event_log;
pub(crate) mod lpo_projection;
pub(crate) mod partial_event_log_struct;

pub use from_event_log::*;
pub use lpo_projection::*;
pub use partial_event_log_struct::*;
