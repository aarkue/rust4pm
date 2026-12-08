//! The eST-Miner: discovering Petri nets by efficiently traversing all candidate places
//!
//! The eST-Miner (Mannel & van der Aalst, "Finding Complex Process-Structures by Exploiting the
//! Token-Game", 2019) is inspired by language-based regions. It starts with one transition per
//! activity (plus silent start and end transitions) and adds places `(I|O)` that can replay
//! enough of the log. All candidate places are organized in trees, such that evaluating a place
//! by token-based replay allows skipping whole subtrees of unfitting places without missing any
//! fitting one. This lets it discover complex structures, such as long-term dependencies and
//! non-free-choice constructs, while filtering infrequent behavior place by place.
//!
//! The implementation follows the PEC architecture of the `SPECpp` framework (Tacke genannt
//! Unterberg, Mannel & van der Aalst): candidates are **p**roposed by traversing the candidate
//! tree, **e**valuated, and **c**omposed into the result by a chain of composers, followed by a
//! post-processing pipeline.
//!
//! # Steps and parameters ([`EstMinerConfig`])
//! - **Traversal** ([`ExpansionStrategy`]): breadth-first (simple places first) or depth-first.
//!   Activities are ordered by their average first occurrence index (Mannel, Epstein & van der
//!   Aalst), which lets underfed and overfed places cut large subtrees. The tree can be limited
//!   by the number of activities connected to a place (`max_depth`, `max_in`, `max_out`).
//!   With `lambda`, subtrees of places whose activities barely follow each other in the log are
//!   skipped (λ-interesting places, Mannel, Epstein & van der Aalst), which makes logs with many
//!   activities feasible. `max_activities` mines only the most frequent activities.
//! - **Evaluation**: a place is fitting if its combined fitness, the minimum of relative and
//!   aggregated fitness (Mannel & van der Aalst, 2024), is at least the noise threshold `tau`.
//!   Candidates are evaluated in parallel; the result does not depend on it. On sequential
//!   traces, a child in the tree is replayed incrementally on its parent's events, merged with
//!   the occurrences of the one activity it adds.
//! - **Composition**: with [`SigmoidDelta`], places are only added if the whole net still
//!   replays a fraction of `tau` of the log, preferring simple places. With
//!   [`EtcComposerConfig`], places are only added if they increase the (ETC) precision of the
//!   net, and places that no longer do are revoked (Groß, Mannel & van der Aalst). Implicit
//!   places are removed concurrently or once at the end ([`ImplicitPlaceRemoval`]; Mannel,
//!   Bergenthum & van der Aalst). With the `est-lp` feature, places implied by any combination
//!   of other places are removed at the end, too (`lp_implicit_places`).
//!   With `uniwired`, at most one place connects any pair of activities (Mannel & van der
//!   Aalst, "Finding Uniwired Petri Nets Using eST-Miner"): selecting a place skips all
//!   candidates connecting one of its pairs, which prunes most of the tree and gives simple
//!   nets that can still express long-term dependencies.
//! - **Post-processing**: removal of activities no replayable trace contains (with delta
//!   selection), merging of places that only differ in self-loops, and final removal of
//!   implicit places.
//!
//! # Partially ordered traces (eST² Miner)
//! [`discover_est2`] and [`discover_est2_net`] run the same pipeline on labeled partial orders,
//! e.g., built from timestamps or start/complete events (`PartialOrderBuildOptions`): a place
//! fits a partial order if it can fire in the net consisting of that place (Folz-Weinstein,
//! Rennert, Mannel, Bergenthum & van der Aalst). ETC-precision guided composition is only
//! available for sequential traces.
//!
//! The search can be stopped early with a soft time limit; the places found so far are then
//! post-processed and returned.
//!
//! # Projection discovery
//! [`discover_est_projection`] replaces self-looping ("flower") places of a perfectly fitting
//! eST net by more precise subnets with silent transitions, discovered with the eST-Miner on the
//! place's projection of the log (Rennert, Mannel & van der Aalst), preserving fitness and
//! precision.
//!
//! [`discover_est_many`] mines a log with several configurations at once: configurations that
//! only differ in how places are selected (e.g., a sweep over delta values) share one traversal
//! of the candidate tree, with the same results as separate runs.
//!
//! # Example
//! ```no_run
//! use process_mining::{EventLog, Importable};
//! use process_mining::core::event_data::case_centric::utils::activity_projection::EventLogActivityProjection;
//! use process_mining::discovery::case_centric::est_miner::{discover_est_net, EstMinerConfig};
//!
//! let log = EventLog::import_from_path("log.xes").unwrap();
//! let projection = EventLogActivityProjection::from(&log);
//! let config = EstMinerConfig {
//!     tau: 0.8,
//!     max_depth: Some(4),
//!     ..Default::default()
//! };
//! let net = discover_est_net(&projection, config).unwrap();
//! ```

use std::time::{Duration, Instant};

use macros_process_mining::{controlled, register_binding};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::{
    core::event_data::case_centric::utils::{
        activity_log::{from_activity_projection, project_event_log, ActivityLog},
        activity_projection::EventLogActivityProjection,
        partial_orders::{PartialOrderActivityProjection, PartialOrderBuildOptions},
    },
    core::event_data::case_centric::EventLogClassifier,
    utils::control::Control,
    AcceptingPetriNet, EventLog,
};

/// Run `$body` with the constant `$w` set to the smallest activity set width (in 64-bit words)
/// that fits `$n` activities (including start and end)
macro_rules! with_width {
    ($n:expr, $w:ident => $body:expr) => {
        match act_set::width_for($n) {
            Some(2) => {
                const $w: usize = 2;
                $body
            }
            Some(4) => {
                const $w: usize = 4;
                $body
            }
            Some(8) => {
                const $w: usize = 8;
                $body
            }
            Some(16) => {
                const $w: usize = 16;
                $body
            }
            _ => Err(EstError::TooManyActivities {
                activities: $n.saturating_sub(2),
                max: act_set::MAX_ACTIVITIES - 2,
            }),
        }
    };
}

mod act_set;
mod composition;
mod config;
mod evaluation;
mod filter;
mod firing_lpo;
mod implicit;
mod log;
mod net_builder;
mod place;
mod postprocessing;
pub mod projection;
mod proposal;
mod stats;
#[cfg(test)]
mod tests;
mod uniwired;

pub use config::{
    EstError, EstMinerConfig, EtcComposerConfig, ExpansionStrategy, ImplicitPlaceRemoval,
    SigmoidDelta,
};
pub use projection::{
    discover_est_projection, discover_est_projection_net, ProjectionOptions, ProjectionResult,
    ReplacedPlace,
};
pub use stats::{EstStats, StopReason};

use composition::{
    cpr::ConcurrentIpr, delta::DeltaComposer, etc::EtcComposer, Composer, Composition,
};
use log::{EstLog, LpoLog, SequenceLog};
use postprocessing::{
    dead_activities::DeadActivityRemoval, final_ipr::FinalIpr, run_pipeline,
    self_loops::SelfLoopMerge, Model, PostContext, PostProcessor,
};
use proposal::{
    interest::Interest,
    ordering::avg_foi_ranks,
    traversal::{run_bfs, run_dfs, Compositions, Counters, SearchEnd, SearchSettings},
    tree::{CandidateTree, TreeLimits},
};
use uniwired::{DirectlyFollows, UniwiredComposer, UniwiredSelfLoops};

/// A place of the discovered net, given by the names of its activities
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, JsonSchema)]
pub struct DiscoveredPlace {
    /// Ingoing activities, sorted by name
    pub inputs: Vec<String>,
    /// Outgoing activities, sorted by name
    pub outputs: Vec<String>,
}

/// Result of the eST-Miner
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EstResult {
    /// The discovered net
    pub net: AcceptingPetriNet,
    /// The places of the net (besides source and sink), sorted
    pub places: Vec<DiscoveredPlace>,
    /// Statistics of the run
    pub stats: EstStats,
}

/// Discover an [`AcceptingPetriNet`] with the eST-Miner, along with statistics of the run
///
/// See the [module documentation](self). Reports progress per tree level (breadth-first) or per
/// window of candidate trees (depth-first). Cancelling returns [`EstError::Cancelled`].
#[controlled]
pub fn discover_est(
    log: &EventLogActivityProjection,
    config: &EstMinerConfig,
    ctl: &Control<'_>,
) -> Result<EstResult, EstError> {
    let (labels, activity_log) = from_activity_projection(log);
    mine_sequences(&labels, &activity_log, config, ctl, false)
}

/// Discover nets with the eST-Miner for several configurations of the same log, sharing work
/// between them
///
/// Returns one result per configuration, in order, each the same as that of [`discover_est`].
/// Configurations that differ only in how places are selected (`delta`, `etc`,
/// `implicit_places`, `merge_self_loop_places`) get the same fitting places from the candidate
/// tree, so they share one traversal of it, which feeds a composition per configuration. This
/// makes sweeps over these parameters, e.g., over the delta value, much faster than separate
/// runs.
///
/// In a shared traversal, the configurations' soft time limit starts at the same time, and
/// `search_ms` in the statistics is the time until the configuration's search ended, which
/// includes the composition of the other configurations.
#[controlled]
pub fn discover_est_many(
    log: &EventLogActivityProjection,
    configs: &[EstMinerConfig],
    ctl: &Control<'_>,
) -> Vec<Result<EstResult, EstError>> {
    let (labels, activity_log) = from_activity_projection(log);
    mine_sequences_many(&labels, &activity_log, configs, ctl, false)
}

/// Discover an [`AcceptingPetriNet`] with the eST-Miner from an [`EventLog`], along with
/// statistics of the run, classifying events with `classifier`
///
/// [`discover_est`] always uses the activity name (`concept:name`); here, any classifier works,
/// e.g., activity name and lifecycle transition. See the [module documentation](self).
#[controlled]
pub fn discover_est_from_log(
    log: &EventLog,
    classifier: &EventLogClassifier,
    config: &EstMinerConfig,
    ctl: &Control<'_>,
) -> Result<EstResult, EstError> {
    let (labels, activity_log) = project_event_log(log, classifier);
    mine_sequences(&labels, &activity_log, config, ctl, false)
}

/// Discover an [`AcceptingPetriNet`] with the eST-Miner
///
/// See the [module documentation](self). The start and end of the process are modeled by
/// silent transitions, with a source place in the initial marking and a sink place in the
/// final marking.
#[controlled]
#[register_binding(stringify_error)]
pub fn discover_est_net(
    log: &EventLogActivityProjection,
    #[bind(default)] config: EstMinerConfig,
    ctl: &Control<'_>,
) -> Result<AcceptingPetriNet, EstError> {
    Ok(ctl.discover_est(log, &config)?.net)
}

/// Discover an [`AcceptingPetriNet`] from partially ordered traces with the eST² Miner, along
/// with statistics of the run
///
/// The eST² Miner (Folz-Weinstein, Rennert, Mannel, Bergenthum & van der Aalst) evaluates
/// candidate places on labeled partial orders instead of sequences: a place fits a partial
/// order if the partial order can fire in the net consisting of that place, so concurrent
/// events do not induce accidental order relations. Everything else is as in
/// [`discover_est`], except that ETC-precision guided composition is not available
/// ([`EstError::IncompatibleOptions`]). For totally ordered traces, the result is the same as
/// that of [`discover_est`].
#[controlled]
pub fn discover_est2(
    log: &PartialOrderActivityProjection,
    config: &EstMinerConfig,
    ctl: &Control<'_>,
) -> Result<EstResult, EstError> {
    config.validate()?;
    let (keep, dropped) = filter::partial_order_keep(log, config.max_activities);
    let n = keep.iter().filter(|k| **k).count() + 2;
    let mut result = with_width!(n, W => {
        let lpos = LpoLog::<W>::from_projection(log, &keep)?;
        run(&lpos, config, ctl, false)
    })?;
    result.stats.filtered_activities = dropped;
    Ok(result)
}

/// Discover an [`AcceptingPetriNet`] from an event log with the eST² Miner, ordering events
/// partially by their timestamps (and lifecycle transitions), see [`PartialOrderBuildOptions`]
///
/// See [`discover_est2`].
#[controlled]
#[register_binding(stringify_error)]
pub fn discover_est2_net(
    log: &EventLog,
    #[bind(default)] partial_order: PartialOrderBuildOptions,
    #[bind(default)] config: EstMinerConfig,
    ctl: &Control<'_>,
) -> Result<AcceptingPetriNet, EstError> {
    let projection = PartialOrderActivityProjection::from_event_log(log, &partial_order)?;
    Ok(ctl.discover_est2(&projection, &config)?.net)
}

/// Mine sequential variants given as an [`ActivityLog`] with activity names `labels`
///
/// Applies the activity filter and picks the smallest activity set width for the log.
pub(crate) fn mine_sequences(
    labels: &[String],
    log: &ActivityLog,
    config: &EstMinerConfig,
    ctl: &Control<'_>,
    label_start_end: bool,
) -> Result<EstResult, EstError> {
    mine_sequences_many(
        labels,
        log,
        std::slice::from_ref(config),
        ctl,
        label_start_end,
    )
    .pop()
    .expect("one result per configuration")
}

/// [`mine_sequences`] for several configurations, sharing traversals (see
/// [`discover_est_many`])
pub(crate) fn mine_sequences_many(
    labels: &[String],
    log: &ActivityLog,
    configs: &[EstMinerConfig],
    ctl: &Control<'_>,
    label_start_end: bool,
) -> Vec<Result<EstResult, EstError>> {
    let mut results: Vec<Option<Result<EstResult, EstError>>> =
        configs.iter().map(|_| None).collect();
    for group in traversal_groups(configs) {
        // The activity filter is part of the traversal key
        let max_activities = configs[group[0]].max_activities;
        let (filtered, dropped) = filter::filter_activity_log(labels, log, max_activities);
        let log = filtered.as_ref().unwrap_or(log);
        let n = log.activities().len() + 2;
        let group_configs: Vec<&EstMinerConfig> = group.iter().map(|&i| &configs[i]).collect();
        let outcome = with_width!(n, W => {
            SequenceLog::<W>::from_activity_log(labels, log)
            .map(|sequences| run_many(&sequences, &group_configs, ctl, label_start_end))
        });
        let outcome = match outcome {
            Ok(rs) => rs,
            Err(e) => group.iter().map(|_| Err(e.clone())).collect(),
        };
        for (&i, mut r) in group.iter().zip(outcome) {
            if let Ok(r) = &mut r {
                r.stats.filtered_activities = dropped.clone();
            }
            results[i] = Some(r);
        }
    }
    results
        .into_iter()
        .map(|r| r.expect("every configuration is in a group"))
        .collect()
}

/// Run the eST-Miner on `log`
pub(crate) fn run<const W: usize, L: EstLog<W>>(
    log: &L,
    config: &EstMinerConfig,
    ctl: &Control<'_>,
    label_start_end: bool,
) -> Result<EstResult, EstError> {
    check(log, config)?;
    Ok(run_shared(log, &[config], ctl, label_start_end)?
        .pop()
        .expect("one result per configuration"))
}

/// Run the eST-Miner on `log` for `configs` with the same [`traversal_key`], sharing one
/// traversal between the valid ones
fn run_many<const W: usize, L: EstLog<W>>(
    log: &L,
    configs: &[&EstMinerConfig],
    ctl: &Control<'_>,
    label_start_end: bool,
) -> Vec<Result<EstResult, EstError>> {
    let checks: Vec<Result<(), EstError>> = configs.iter().map(|c| check(log, c)).collect();
    let valid: Vec<&EstMinerConfig> = configs
        .iter()
        .zip(&checks)
        .filter(|(_, ch)| ch.is_ok())
        .map(|(c, _)| *c)
        .collect();
    let shared = if valid.is_empty() {
        Ok(Vec::new())
    } else {
        run_shared(log, &valid, ctl, label_start_end)
    };
    let mut shared = match shared {
        Ok(rs) => rs.into_iter().map(Ok).collect::<Vec<_>>(),
        Err(e) => valid.iter().map(|_| Err(e.clone())).collect(),
    }
    .into_iter();
    checks
        .into_iter()
        .map(|ch| match ch {
            Ok(()) => shared.next().expect("one result per valid configuration"),
            Err(e) => Err(e),
        })
        .collect()
}

/// Errors of `config` on `log`
fn check<const W: usize, L: EstLog<W>>(log: &L, config: &EstMinerConfig) -> Result<(), EstError> {
    config.validate()?;
    if config.etc.is_some() && !log.is_sequential() {
        return Err(EstError::IncompatibleOptions(
            "ETC-based composition is only available for sequential logs".to_string(),
        ));
    }
    Ok(())
}

/// The parts of `config` that determine the traversal: configurations that agree on them get
/// the same fitting places in the same order, and can share a traversal
fn traversal_key(config: &EstMinerConfig) -> EstMinerConfig {
    EstMinerConfig {
        delta: None,
        etc: None,
        implicit_places: ImplicitPlaceRemoval::None,
        merge_self_loop_places: false,
        ..config.clone()
    }
}

/// Group the indices of `configs` by [`traversal_key`], in order of first occurrence
fn traversal_groups(configs: &[EstMinerConfig]) -> Vec<Vec<usize>> {
    let mut groups: Vec<(EstMinerConfig, Vec<usize>)> = Vec::new();
    for (i, c) in configs.iter().enumerate() {
        let key = traversal_key(c);
        // A uniwired traversal skips candidates depending on its own selection
        if c.uniwired {
            groups.push((key, vec![i]));
            continue;
        }
        match groups.iter_mut().find(|(k, _)| !k.uniwired && *k == key) {
            Some((_, g)) => g.push(i),
            None => groups.push((key, vec![i])),
        }
    }
    groups.into_iter().map(|(_, g)| g).collect()
}

/// Whether every perfectly fitting place within the limits ends up in the model (or is implied
/// by it), which implicit place removal may rely on
fn is_complete(config: &EstMinerConfig) -> bool {
    config.tau >= 1.0
        && config.delta.is_none()
        && config.etc.is_none()
        && !config.uniwired
        && config.time_limit_ms.is_none()
}

/// Run the eST-Miner on `log` for valid `configs` with the same [`traversal_key`], sharing one
/// traversal
pub(crate) fn run_shared<const W: usize, L: EstLog<W>>(
    log: &L,
    configs: &[&EstMinerConfig],
    ctl: &Control<'_>,
    label_start_end: bool,
) -> Result<Vec<EstResult>, EstError> {
    let first = configs[0];
    let started = Instant::now();
    let deadline = first
        .time_limit_ms
        .map(|ms| started + Duration::from_millis(ms));
    let limits = TreeLimits {
        max_depth: first.max_depth.unwrap_or(usize::MAX),
        max_in: first.max_in.unwrap_or(usize::MAX),
        max_out: first.max_out.unwrap_or(usize::MAX),
    };
    let interest = first.lambda.map(|lambda| Interest::new(log, lambda));
    let tree = CandidateTree::new(avg_foi_ranks(log), log.start(), log.end(), limits, interest);

    let dyn_log: &dyn EstLog<W> = log;
    let mut targets = Compositions::new(configs.iter().map(|config| {
        let mut chain: Vec<Box<dyn Composer<W> + '_>> = Vec::new();
        if config.uniwired {
            chain.push(Box::new(UniwiredComposer::new(log.num_activities())));
        }
        if let Some(delta) = config.delta {
            chain.push(Box::new(DeltaComposer::new(dyn_log, config.tau, delta)));
        }
        if let Some(etc) = config.etc {
            chain.push(Box::new(EtcComposer::new(dyn_log, etc.rho)));
        }
        if config.implicit_places == ImplicitPlaceRemoval::Concurrent {
            chain.push(Box::new(ConcurrentIpr::new(
                dyn_log,
                is_complete(config),
                config.parallel,
            )));
        }
        (
            Composition::new(chain),
            config.delta.map_or(0, |d| d.extra_depth),
        )
    }));
    if first.uniwired {
        targets = targets.ordered_by(DirectlyFollows::new(log));
    }
    let counters = Counters::default();
    let settings = SearchSettings {
        tau: first.tau,
        parallel: first.parallel,
        deadline,
    };
    match first.expansion {
        ExpansionStrategy::Bfs => run_bfs(log, &tree, &settings, &mut targets, &counters, ctl)?,
        ExpansionStrategy::Dfs => run_dfs(log, &tree, &settings, &mut targets, &counters, ctl)?,
    }
    configs
        .iter()
        .zip(targets.targets)
        .map(|(config, target)| {
            let end = target.end.expect("every search ends");
            finish_run(
                log,
                config,
                target.composition,
                end,
                started,
                limits,
                ctl,
                label_start_end,
            )
        })
        .collect()
}

/// Post-process the places of `composition` and build the result
#[allow(clippy::too_many_arguments)]
fn finish_run<const W: usize, L: EstLog<W>>(
    log: &L,
    config: &EstMinerConfig,
    composition: Composition<'_, W>,
    end: SearchEnd,
    started: Instant,
    limits: TreeLimits,
    ctl: &Control<'_>,
    label_start_end: bool,
) -> Result<EstResult, EstError> {
    let stop_reason = end.reason;
    let search_ms = end.at.duration_since(started).as_millis() as u64;
    let precision = composition.precision();
    let counts = composition.counts;
    let composition_ms = composition.time.as_millis() as u64;
    let candidates = composition.finish();
    let selected = candidates.len() as u64;

    let post_started = Instant::now();
    let mut steps: Vec<Box<dyn PostProcessor<W>>> = Vec::new();
    if config.delta.is_some() {
        steps.push(Box::new(DeadActivityRemoval));
    }
    if config.uniwired {
        steps.push(Box::new(UniwiredSelfLoops {
            tau: config.tau,
            keep_replayable: config.delta.is_some(),
        }));
    }
    if config.merge_self_loop_places {
        steps.push(Box::new(SelfLoopMerge));
    }
    if config.implicit_places != ImplicitPlaceRemoval::None {
        steps.push(Box::new(FinalIpr));
        #[cfg(feature = "est-lp")]
        if config.lp_implicit_places {
            steps.push(Box::new(postprocessing::lp_ipr::LpIpr {
                parallel: config.parallel,
            }));
        }
    }
    let ctx = PostContext {
        log,
        complete: is_complete(config) && stop_reason == StopReason::Exhausted,
        limits,
    };
    let model = run_pipeline(
        &steps,
        Model {
            places: candidates.into_iter().map(|c| c.place).collect(),
            removed_activities: act_set::ActSet::EMPTY,
        },
        &ctx,
    );
    ctl.check()?;
    let postprocessing_ms = post_started.elapsed().as_millis() as u64;

    let names = log.activities();
    let net = net_builder::build_net(
        names,
        log.start(),
        log.end(),
        model.removed_activities,
        &model.places,
        label_start_end,
    );
    let mut places: Vec<DiscoveredPlace> = model
        .places
        .iter()
        .map(|p| {
            let (inputs, outputs) = p.names(names);
            DiscoveredPlace { inputs, outputs }
        })
        .collect();
    places.sort();
    places.dedup();
    let mut removed_activities: Vec<String> = model
        .removed_activities
        .iter()
        .map(|a| names[a as usize].clone())
        .collect();
    removed_activities.sort();
    let stats = EstStats {
        stop_reason,
        candidates_visited: end.visited,
        candidates_evaluated: end.evaluated,
        candidates_inherited_overfed: end.inherited_overfed,
        variant_replays: end.variant_replays,
        interest_pruned_subtrees: end.interest_pruned,
        uniwired_pruned_subtrees: end.excluded,
        fitting_places: end.fitting,
        proposed_places: counts.proposed,
        accepted_places: counts.accepted,
        rejected_places: counts.rejected,
        deferred_places: counts.deferred,
        revoked_places: counts.revoked,
        postprocessing_removed_places: (selected as usize).saturating_sub(places.len()) as u64,
        filtered_activities: Vec::new(),
        removed_activities,
        final_places: places.len() as u64,
        precision,
        search_ms,
        composition_ms,
        postprocessing_ms,
    };
    Ok(EstResult { net, places, stats })
}
