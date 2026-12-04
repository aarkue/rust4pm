//! Statistics of an eST-Miner run

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Why the search for places ended
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub enum StopReason {
    /// All admissible candidates were visited
    Exhausted,
    /// The soft time limit was reached
    TimeLimit,
    /// The ETC precision of the model reached `ρ`
    PrecisionReached,
}

/// Counters and timings of an eST-Miner run
///
/// All counters are the same with and without parallelism.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct EstStats {
    /// Why the search ended
    pub stop_reason: StopReason,
    /// Candidate places visited in the candidate tree
    pub candidates_visited: u64,
    /// Candidate places replayed on the log
    pub candidates_evaluated: u64,
    /// Candidate places known to be overfed from their parent, which were not replayed
    pub candidates_inherited_overfed: u64,
    /// Fitting candidate places
    pub fitting_places: u64,
    /// Trace variants replayed on candidate places
    pub variant_replays: u64,
    /// Subtrees of the candidate tree skipped because their root was not λ-interesting
    pub interest_pruned_subtrees: u64,
    /// Subtrees of the candidate tree skipped because their root would connect a pair of
    /// activities that is already connected (`uniwired`)
    pub uniwired_pruned_subtrees: u64,
    /// Fitting places proposed to the composers
    pub proposed_places: u64,
    /// Places the composers accepted
    pub accepted_places: u64,
    /// Places the composers rejected
    pub rejected_places: u64,
    /// Places deferred for re-evaluation (and never accepted or rejected later)
    pub deferred_places: u64,
    /// Accepted places that were revoked later (e.g., because they became implicit)
    pub revoked_places: u64,
    /// Places removed in post-processing
    pub postprocessing_removed_places: u64,
    /// Activities removed before mining by `max_activities`
    pub filtered_activities: Vec<String>,
    /// Activities removed in post-processing because no replayable trace contains them
    pub removed_activities: Vec<String>,
    /// Places in the returned net, besides the source and sink places
    pub final_places: u64,
    /// ETC precision of the selected places as tracked by the ETC composer
    pub precision: Option<f64>,
    /// Time spent searching (proposal and evaluation), in milliseconds
    pub search_ms: u64,
    /// Time spent composing, in milliseconds (part of `search_ms`)
    pub composition_ms: u64,
    /// Time spent post-processing, in milliseconds
    pub postprocessing_ms: u64,
}

impl EstStats {
    /// The statistics without timings, e.g., to compare runs
    pub fn without_timings(&self) -> Self {
        Self {
            search_ms: 0,
            composition_ms: 0,
            postprocessing_ms: 0,
            ..self.clone()
        }
    }
}
