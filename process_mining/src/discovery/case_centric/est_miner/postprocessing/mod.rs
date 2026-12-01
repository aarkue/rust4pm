//! Post-processing: a pipeline of model transformations that runs once after the search
//!
//! Composition decides about each place locally; post-processing takes a last global look at
//! the selected places (`SPECpp`). It also cleans up after a search stopped early.

use super::{act_set::ActSet, log::EstLog, place::Place};

pub(crate) mod dead_activities;
pub(crate) mod final_ipr;
pub(crate) mod self_loops;

/// The model being post-processed
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Model {
    /// Selected places
    pub(crate) places: Vec<Place>,
    /// Activities removed from the model
    pub(crate) removed_activities: ActSet,
}

/// Context of post-processing
#[derive(Clone, Copy)]
pub(crate) struct PostContext<'a> {
    /// The log
    pub(crate) log: &'a dyn EstLog,
    /// Whether all perfectly fitting places within the limits were selected (`τ = 1`, no
    /// selection, no early stop), which implicit place removal can rely on
    pub(crate) complete: bool,
    /// Limits of the candidate tree
    pub(crate) limits: super::proposal::tree::TreeLimits,
}

impl std::fmt::Debug for PostContext<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostContext")
            .field("complete", &self.complete)
            .field("limits", &self.limits)
            .finish()
    }
}

/// One step of the post-processing pipeline
pub(crate) trait PostProcessor {
    /// Transform the model
    fn apply(&self, model: Model, ctx: &PostContext<'_>) -> Model;
}

/// Run `steps` in order
pub(crate) fn run_pipeline(
    steps: &[Box<dyn PostProcessor>],
    mut model: Model,
    ctx: &PostContext<'_>,
) -> Model {
    for s in steps {
        model = s.apply(model, ctx);
    }
    model
}
