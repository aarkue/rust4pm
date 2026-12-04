//! Parameters of the eST-Miner and its errors

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::core::event_data::case_centric::utils::partial_orders::PartialOrderError;
use crate::utils::control::Cancelled;

/// Order in which the candidate tree is traversed
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
pub enum ExpansionStrategy {
    /// Depth-first, one candidate tree after the other (Mannel & van der Aalst, 2019)
    ///
    /// Keeps only one path per tree in memory.
    Dfs,
    /// Breadth-first, level by level across all trees, i.e., simpler places first
    ///
    /// Required by [`SigmoidDelta`] place selection.
    #[default]
    Bfs,
}

/// Sigmoid delta place selection (Mannel & van der Aalst, "Discovering Process Models with
/// Long-Term Dependencies while Providing Guarantees and Filtering Infrequent Behavior
/// Patterns", 2024)
///
/// A fitting place `p` is only added to the selected places `P` if the traces `P ∪ {p}` can
/// replay are still at least a fraction of `τ` of the log (otherwise `p` is discarded), and if
/// adding `p` loses at most `adapt(δ, p) · |L|` of the traces `P` could replay (otherwise `p` is
/// queued and re-evaluated later). With this, the returned net replays at least `τ · |L|` traces
/// and has no dead transitions.
///
/// `adapt(δ, (I|O)) = δ · (2 / (1 + e^(−s / (|I|+|O|) · (d − (|I|+|O|)))) − 1)`, where `d` is the
/// current tree depth: places as complex as the current level may only be added if they lose no
/// traces at all, simpler places may lose up to `δ`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(default)]
pub struct SigmoidDelta {
    /// Maximal fraction `δ ∈ [0, 1]` of the log a single place may make unreplayable
    pub delta: f64,
    /// Steepness `s ≥ 1` of the adaption function
    pub steepness: f64,
    /// Maximal number of places kept for re-evaluation (`Q≤`), `None` for no limit
    pub queue_limit: Option<usize>,
    /// Number of additional re-evaluation rounds of the queue after the traversal (`d+`), each
    /// with the tree depth incremented by one
    pub extra_depth: usize,
}

impl Default for SigmoidDelta {
    fn default() -> Self {
        Self {
            delta: 0.2,
            steepness: 4.0,
            queue_limit: Some(10_000),
            extra_depth: 0,
        }
    }
}

/// ETC-precision guided composition (Groß, Mannel & van der Aalst, "Enhancing the Applicability
/// of the eST-Miner: Efficient Precision-Guided Implicit Place Avoidance", 2023)
///
/// A fitting place is only added if it reduces the escaping edges of the current model, and
/// places that no longer restrict any escaping edge after an addition are removed again. This
/// avoids most implicit places during the search. Only available for sequential logs.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(default)]
pub struct EtcComposerConfig {
    /// Stop the search once the (approximated) ETC precision of the model reaches `ρ ∈ [0, 1]`
    ///
    /// With `1.0`, stopping does not change the result.
    pub rho: f64,
}

impl Default for EtcComposerConfig {
    fn default() -> Self {
        Self { rho: 1.0 }
    }
}

/// How implicit places are removed (Mannel, Bergenthum & van der Aalst, "Removing Implicit
/// Places Using Regions for Process Discovery", 2020)
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
pub enum ImplicitPlaceRemoval {
    /// Keep all selected places
    None,
    /// Check for implicit places whenever a place is added, keeping the intermediate model small
    #[default]
    Concurrent,
    /// Remove implicit places once, after the search
    Final,
}

/// Parameters of the eST-Miner
///
/// See the [module documentation](super) for the algorithm.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(default)]
pub struct EstMinerConfig {
    /// Noise threshold `τ ∈ [0, 1]`: the fraction of traces a place has to replay to be fitting
    ///
    /// Fitness is the combined fitness of Mannel & van der Aalst (2024): both the fraction of
    /// fitting traces among those containing any activity of the place, and, for each activity
    /// of the place, among those containing that activity, have to be at least `τ`.
    pub tau: f64,
    /// Traversal order of the candidate tree
    pub expansion: ExpansionStrategy,
    /// Maximal number of activities `|I| + |O|` connected to a place (`None` for no limit)
    pub max_depth: Option<usize>,
    /// Maximal number of ingoing activities `|I|` of a place (`None` for no limit)
    pub max_in: Option<usize>,
    /// Maximal number of outgoing activities `|O|` of a place (`None` for no limit)
    pub max_out: Option<usize>,
    /// Interest threshold `λ ∈ [0, 1]` for pruning uninteresting places (`None` to disable)
    ///
    /// The interest score of a place `(I|O)` is the minimum, over `a ∈ I` and `b ∈ O`, of the
    /// fraction of traces containing both `a` and `b` in which `b` eventually follows `a`
    /// (Mannel, Epstein & van der Aalst, Def. 9). Places below `λ` describe dependencies the log
    /// barely supports; since the score can only decrease further down the candidate tree, their
    /// whole subtrees are skipped. This heuristic drastically shrinks the search for logs with
    /// many activities, but may skip fitting places.
    pub lambda: Option<f64>,
    /// Only keep the `k` activities occurring in the most traces (`None` to keep all)
    ///
    /// Events of other activities are removed from the traces before mining, so the net does
    /// not contain them. Ties are broken by activity name.
    pub max_activities: Option<usize>,
    /// Sigmoid delta place selection (`None` adds every fitting place)
    pub delta: Option<SigmoidDelta>,
    /// ETC-precision guided composition (`None` to disable)
    pub etc: Option<EtcComposerConfig>,
    /// Implicit place removal
    pub implicit_places: ImplicitPlaceRemoval,
    /// After implicit place removal, also remove places implied by any non-negative combination
    /// of other places, found with the linear program of Garcia-Valles & Colom (1999)
    ///
    /// The pairwise criterion of `implicit_places` misses places implied by three or more places
    /// or by weighted sums. A place is only removed if it is implicit for the initial marking and,
    /// in the reverse net, for the final marking, so the traces the net accepts (and its
    /// fitness) stay the same. Needs the `est-lp` feature, and is on by default if it is
    /// enabled. Has no effect if `implicit_places` is [`ImplicitPlaceRemoval::None`].
    pub lp_implicit_places: bool,
    /// Merge places that only differ in self-loops
    pub merge_self_loop_places: bool,
    /// Discover a uniwired net: at most one place connects any pair of activities
    ///
    /// Follows Mannel & van der Aalst, "Finding Uniwired Petri Nets Using eST-Miner" (2019): the
    /// tree is traversed breadth-first, so each pair of activities is connected by the simplest
    /// fitting place. Of the fitting places of a level that connect the same pair, the one
    /// with the highest directly-follows score `Σ_{x∈I, y∈O} #(x, y) / (|I|·|O|)` is chosen.
    /// Once a place is selected, all candidates connecting one of its pairs are skipped with
    /// their subtrees, which makes the search much faster. Places with self-loops are not
    /// searched; instead, each selected place gets the self-loops it still fits with (each
    /// activity at most one, preferring places with higher scores). Requires breadth-first
    /// expansion.
    pub uniwired: bool,
    /// Soft time limit for the search in milliseconds
    ///
    /// When reached, the search stops, the places found so far are post-processed and returned.
    pub time_limit_ms: Option<u64>,
    /// Evaluate candidate places in parallel
    ///
    /// The result is the same either way.
    pub parallel: bool,
}

impl Default for EstMinerConfig {
    fn default() -> Self {
        Self {
            tau: 1.0,
            expansion: ExpansionStrategy::Bfs,
            max_depth: Some(5),
            max_in: None,
            max_out: None,
            lambda: None,
            max_activities: None,
            delta: None,
            etc: None,
            implicit_places: ImplicitPlaceRemoval::Concurrent,
            lp_implicit_places: cfg!(feature = "est-lp"),
            merge_self_loop_places: true,
            uniwired: false,
            time_limit_ms: None,
            parallel: true,
        }
    }
}

impl EstMinerConfig {
    /// Check that the parameters are in range and fit together
    pub fn validate(&self) -> Result<(), EstError> {
        let in_unit = |x: f64| (0.0..=1.0).contains(&x);
        if !in_unit(self.tau) {
            return Err(EstError::InvalidParameter(format!(
                "tau must be in [0, 1], got {}",
                self.tau
            )));
        }
        if let Some(d) = &self.delta {
            if !in_unit(d.delta) {
                return Err(EstError::InvalidParameter(format!(
                    "delta must be in [0, 1], got {}",
                    d.delta
                )));
            }
            if d.steepness.is_nan() || d.steepness < 1.0 {
                return Err(EstError::InvalidParameter(format!(
                    "steepness must be at least 1, got {}",
                    d.steepness
                )));
            }
            if self.expansion != ExpansionStrategy::Bfs {
                return Err(EstError::IncompatibleOptions(
                    "sigmoid delta place selection requires breadth-first expansion".to_string(),
                ));
            }
        }
        if self.lp_implicit_places && !cfg!(feature = "est-lp") {
            return Err(EstError::IncompatibleOptions(
                "lp_implicit_places requires the `est-lp` feature".to_string(),
            ));
        }
        if self.uniwired && self.expansion != ExpansionStrategy::Bfs {
            return Err(EstError::IncompatibleOptions(
                "uniwired discovery requires breadth-first expansion".to_string(),
            ));
        }
        if let Some(l) = self.lambda {
            if !in_unit(l) {
                return Err(EstError::InvalidParameter(format!(
                    "lambda must be in [0, 1], got {l}"
                )));
            }
        }
        if let Some(e) = &self.etc {
            if !in_unit(e.rho) {
                return Err(EstError::InvalidParameter(format!(
                    "rho must be in [0, 1], got {}",
                    e.rho
                )));
            }
        }
        for (name, limit) in [
            ("max_depth", self.max_depth),
            ("max_in", self.max_in),
            ("max_out", self.max_out),
            ("max_activities", self.max_activities),
        ] {
            if limit == Some(0) {
                return Err(EstError::InvalidParameter(format!(
                    "{name} must be at least 1"
                )));
            }
        }
        Ok(())
    }
}

/// Error of the eST-Miner
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub enum EstError {
    /// A parameter is out of range
    InvalidParameter(String),
    /// The parameters contradict each other or the input
    IncompatibleOptions(String),
    /// The log has no traces
    EmptyLog,
    /// The log has more activities than supported
    TooManyActivities {
        /// Number of activities in the log
        activities: usize,
        /// Maximal number of supported activities
        max: usize,
    },
    /// The log already uses the name of the artificial start or end activity
    ReservedActivityName(String),
    /// The partially ordered traces could not be built
    PartialOrder(PartialOrderError),
    /// The computation was cancelled through its [`Control`](crate::Control)
    Cancelled,
}

impl std::fmt::Display for EstError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidParameter(m) => write!(f, "invalid parameter: {m}"),
            Self::IncompatibleOptions(m) => write!(f, "incompatible options: {m}"),
            Self::EmptyLog => write!(f, "the log has no traces"),
            Self::TooManyActivities { activities, max } => write!(
                f,
                "the log has {activities} activities, but at most {max} are supported"
            ),
            Self::ReservedActivityName(n) => {
                write!(
                    f,
                    "the activity name {n:?} is reserved for artificial activities"
                )
            }
            Self::PartialOrder(e) => write!(f, "invalid partial order: {e}"),
            Self::Cancelled => write!(f, "{Cancelled}"),
        }
    }
}

impl std::error::Error for EstError {}

impl From<Cancelled> for EstError {
    fn from(_: Cancelled) -> Self {
        Self::Cancelled
    }
}

impl From<PartialOrderError> for EstError {
    fn from(e: PartialOrderError) -> Self {
        Self::PartialOrder(e)
    }
}
