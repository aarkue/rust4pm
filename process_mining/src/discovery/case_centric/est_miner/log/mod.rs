//! The event data the eST-Miner discovers from
//!
//! Everything above the evaluation of a single place on a single trace variant only depends on
//! [`EstLog`], so the same traversal, composition and post-processing work on sequential traces
//! ([`SequenceLog`]) and on labeled partial orders.

use super::{
    act_set::{Act, ActSet},
    place::Place,
};

pub(crate) mod partial_order;
pub(crate) mod sequential;

pub(crate) use partial_order::LpoLog;
pub(crate) use sequential::SequenceLog;

/// Outcome of replaying one trace variant on one place
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub(crate) struct VariantReplay {
    /// At some point, an outgoing activity was executed without a token in the place
    pub(crate) underfed: bool,
    /// Tokens remain in the place after the trace
    pub(crate) overfed: bool,
}

impl VariantReplay {
    /// Neither underfed nor overfed
    pub(crate) fn fitting(self) -> bool {
        !self.underfed && !self.overfed
    }
}

/// A log of weighted trace variants over at most 128 activities, each starting with a unique
/// artificial start activity and ending with a unique artificial end activity
pub(crate) trait EstLog: Sync {
    /// Activity names, indexed by [`Act`]
    fn activities(&self) -> &[String];
    /// The artificial start activity ▶
    fn start(&self) -> Act;
    /// The artificial end activity ■
    fn end(&self) -> Act;
    /// Number of traces per variant
    fn weights(&self) -> &[u64];
    /// The activities occurring in each variant
    fn contains(&self) -> &[ActSet];
    /// Replay variant `variant` on `place`
    fn replay(&self, variant: usize, place: &Place) -> VariantReplay;
    /// For each activity occurring in the variant, the (1-based) index at which it first occurs
    ///
    /// For partial orders, this is the length of the longest chain from the start node.
    fn first_occurrences(&self, variant: usize) -> Vec<(Act, f64)>;
    /// The variants as activity sequences, if the log is sequential
    fn sequences(&self) -> Option<&[Vec<Act>]> {
        None
    }

    /// Number of variants
    fn num_variants(&self) -> usize {
        self.weights().len()
    }
    /// Number of activities, including start and end
    fn num_activities(&self) -> usize {
        self.activities().len()
    }
    /// Total number of traces
    fn total_weight(&self) -> u64 {
        self.weights().iter().sum()
    }
}
