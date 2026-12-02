//! The activity-projected event log the Inductive Miner recurses on
//!
//! The miner only looks at the activity sequence of a trace, so it works on an [`ActivityLog`],
//! which stores trace variants over `usize` activity ids with their counts. The type is shared
//! with other discovery algorithms and lives in
//! [`activity_log`](crate::core::event_data::case_centric::utils::activity_log).

pub(crate) use crate::core::event_data::case_centric::utils::activity_log::*;
