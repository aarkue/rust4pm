//! Evaluation of candidate places
//!
//! Following the `SPECpp` framework, an *individual* evaluation only depends on the place and the
//! log, and can therefore run in parallel ([`fitness`]); a *relative* evaluation also depends on
//! the current intermediate result and runs during composition
//! ([`implicit`](super::implicit)).

pub(crate) mod fitness;

pub(crate) use fitness::{evaluate_place, PlaceEvaluation};
