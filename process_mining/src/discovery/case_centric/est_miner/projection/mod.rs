//! Projection discovery with the eST-Miner (Rennert, Mannel & van der Aalst, "Improving the
//! eST-Miner Models by Replacing Imprecise Structures Using Place Projection", ATAED 2023)
//!
//! The eST-Miner only discovers nets with one transition per activity, so it models optional
//! behavior with self-loops: a place whose transitions may fire any number of times while it
//! holds a token ("flower" places). This keeps fitness but costs precision. Projection discovery
//! replaces such places by more precise subnets with silent transitions:
//!
//! 1. A *candidate* is a place `p` that is empty initially and finally, safe, and has one-looping
//!    transitions `T↺ = •p ∩ p•` (Sec. 4.1).
//! 2. Its *place projection log* has one trace for every maximal part of a firing sequence of
//!    the log during which `p` holds a token: the activities of `T↺` fired in it (Def. 4.3). The
//!    empty trace occurs if the looping transitions were skipped.
//! 3. The eST-Miner discovers a net on the projection log without empty traces; if there were
//!    empty traces, a silent transition from the initially to the finally marked places makes
//!    the net skippable.
//! 4. The same is applied to the discovered net (recursion), then it replaces `p` and `T↺`
//!    (Def. 4.4): the other producers of `p` produce into its initially marked places, the other
//!    consumers of `p` consume from its finally marked ones, and its transitions get the other
//!    arcs of the looping transition with the same label.
//!
//! The paper proves that fitness and precision are preserved (Theorems 4.1, 4.2): every trace
//! of the log stays replayable and no trace becomes replayable that was not before. As
//! preprocessing, places forming loops over several places (*k-loops*, Def. 4.1) can be merged
//! into one place first (Sec. 4.3); precision is then preserved with respect to the merged net.
//! Afterwards, series places around silent transitions are fused for readability.
//!
//! A place is not replaced if the subnet is a flower again (its places let all activities fire
//! any number of times), as that would not improve precision.
//!
//! The eST-Miner's places that only differ in self-loops are merged into one place, as in the
//! nets of the paper. If projecting such a merged place does not improve it (its subnet is a
//! flower again), its looping transitions are partitioned (Sec. 4.3, which leaves the heuristic
//! open): the places it was merged from are projected, in order, as long as their looping
//! transitions are disjoint from those of the ones already replaced; the looping transitions
//! none of the replaced ones covers form one more block, which is projected, too, or kept as a
//! place. The merged place is removed. Splitting a place into places with the same non-loop
//! arcs and a partition of its self-loops does not change the language.
//!
//! Like the paper, this needs a perfectly fitting net (`tau = 1`), whose firing sequences are
//! unique. Safety of a place is checked on the firing sequences of the log. Places whose looping
//! transitions overlap are not replaced in the same step; partitioning looping transitions
//! (Sec. 4.3) is not implemented, as the paper does it by hand.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use macros_process_mining::{controlled, register_binding};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::{
    core::event_data::case_centric::utils::{
        activity_log::{from_activity_projection, ActivityLog},
        activity_projection::{EventLogActivityProjection, END_ACTIVITY, START_ACTIVITY},
    },
    utils::control::Control,
    AcceptingPetriNet,
};

use super::{filter, mine_sequences, DiscoveredPlace, EstError, EstMinerConfig, EstResult};

mod net;
#[cfg(test)]
mod tests;

use net::Net;

/// Options of projection discovery
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(default)]
pub struct ProjectionOptions {
    /// How deep projections are nested: places of a discovered subnet are replaced again, up to
    /// this depth (`0` replaces no place)
    pub max_recursion: usize,
    /// Merge places forming loops over several places (k-loops) into one place before
    /// projecting, so that their loops are replaced, too
    ///
    /// A merge is only kept if the merged place is replaced. The merged place allows more
    /// behavior than the loop, so the result is only guaranteed to be at least as precise as the
    /// merged net; on real logs, merging rarely helps and can keep other places from being
    /// replaced.
    pub merge_k_loops: bool,
    /// Fuse places in series with silent transitions afterwards, for readability
    pub reduce_silent_transitions: bool,
}

impl Default for ProjectionOptions {
    fn default() -> Self {
        ProjectionOptions {
            max_recursion: 8,
            merge_k_loops: false,
            reduce_silent_transitions: true,
        }
    }
}

/// A place that was replaced by a subnet
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ReplacedPlace {
    /// Nesting depth: `0` for places of the eST-Miner net, `1` for places of a subnet, ...
    pub depth: usize,
    /// The place, with its looping activities in both its inputs and outputs
    pub place: DiscoveredPlace,
    /// The activities of its one-looping transitions
    pub looping: Vec<String>,
    /// Traces of its place projection log
    pub projected_traces: u64,
    /// Empty traces among them (the subnet is skippable if there are any)
    pub empty_traces: u64,
    /// Places of the subnet that replaced it, before nested replacements
    pub subnet_places: usize,
}

/// Result of projection discovery
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProjectionResult {
    /// The discovered net, with silent transitions
    pub net: AcceptingPetriNet,
    /// The eST-Miner result projection discovery started from
    pub est: EstResult,
    /// The replaced places, in the order they were replaced (nested ones first)
    pub replaced: Vec<ReplacedPlace>,
    /// Places merged because they formed k-loops (`merge_k_loops`)
    pub merged_k_loops: Vec<Vec<DiscoveredPlace>>,
    /// Places and transitions of the returned net
    pub places: usize,
    /// Transitions of the returned net (including silent ones)
    pub transitions: usize,
}

/// Discover an [`AcceptingPetriNet`] with silent transitions by projection discovery with the
/// eST-Miner, along with the eST-Miner result it started from
///
/// See the [module documentation](self). `config` must have `tau = 1`; it is also used to mine
/// the subnets.
#[controlled]
pub fn discover_est_projection(
    log: &EventLogActivityProjection,
    config: &EstMinerConfig,
    options: &ProjectionOptions,
    ctl: &Control<'_>,
) -> Result<ProjectionResult, EstError> {
    Ok(run(log, config, options, ctl)?.result)
}

/// A projection discovery run, with the nets for inspection
pub(crate) struct Run {
    pub(crate) result: ProjectionResult,
    /// Activity names (ids of the nets)
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) labels: Vec<String>,
    /// The net of the eST-Miner
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) base: Net,
    /// The returned net
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) net: Net,
}

pub(crate) fn run(
    log: &EventLogActivityProjection,
    config: &EstMinerConfig,
    options: &ProjectionOptions,
    ctl: &Control<'_>,
) -> Result<Run, EstError> {
    config.validate()?;
    if config.tau < 1.0 {
        return Err(EstError::IncompatibleOptions(
            "projection discovery needs perfectly fitting places (tau = 1)".to_string(),
        ));
    }
    let (labels, activity_log) = from_activity_projection(log);
    // Places that only differ in self-loops are merged here instead, keeping the places each
    // merged one came from (see `Level`)
    let config = &EstMinerConfig {
        merge_self_loop_places: false,
        ..config.clone()
    };
    let est = mine_sequences(&labels, &activity_log, config, ctl, false)?;
    // The traces the eST-Miner saw
    let (filtered, _) = filter::filter_activity_log(&labels, &activity_log, config.max_activities);
    let traces: Vec<(Vec<usize>, u64)> = filtered
        .as_ref()
        .unwrap_or(&activity_log)
        .variants()
        .iter()
        .map(|v| (v.activities.clone(), v.count))
        .collect();
    let acts = filtered.as_ref().unwrap_or(&activity_log).activities();
    let id_of: HashMap<&str, usize> = labels
        .iter()
        .enumerate()
        .map(|(i, l)| (l.as_str(), i))
        .collect();
    let Level { net: base, parts } = Level::new(&acts, &est.places, &id_of);
    let mut net = base.clone();
    let mut refiner = Refiner {
        labels: &labels,
        config: EstMinerConfig {
            max_activities: None,
            ..config.clone()
        },
        options,
        ctl,
        replaced: Vec::new(),
        merged: Vec::new(),
    };
    refiner.refine(&mut net, &parts, &traces, 0)?;
    if options.reduce_silent_transitions {
        net.reduce_silent();
    }
    // The paper's guarantee, checked: every trace of the log stays replayable
    let fits = traces.iter().all(|(t, _)| net.accepts(t));
    debug_assert!(fits, "projection discovery lost fitness");
    let (net, replaced, merged) = if fits {
        (net, refiner.replaced, refiner.merged)
    } else {
        (base.clone(), Vec::new(), Vec::new())
    };
    let (places, transitions) = net.size();
    Ok(Run {
        result: ProjectionResult {
            net: net.to_accepting(&labels),
            est,
            replaced,
            merged_k_loops: merged,
            places,
            transitions,
        },
        labels,
        base,
        net,
    })
}

/// Discover an [`AcceptingPetriNet`] with silent transitions by projection discovery with the
/// eST-Miner
///
/// See [`discover_est_projection`].
#[controlled]
#[register_binding(stringify_error)]
pub fn discover_est_projection_net(
    log: &EventLogActivityProjection,
    #[bind(default)] config: EstMinerConfig,
    #[bind(default)] options: ProjectionOptions,
    ctl: &Control<'_>,
) -> Result<AcceptingPetriNet, EstError> {
    Ok(ctl.discover_est_projection(log, &config, &options)?.net)
}

/// Applies projection discovery to nets from the eST-Miner, recursively
struct Refiner<'a, 'c> {
    labels: &'a [String],
    /// Configuration for mining subnets
    config: EstMinerConfig,
    options: &'a ProjectionOptions,
    ctl: &'a Control<'c>,
    replaced: Vec<ReplacedPlace>,
    merged: Vec<Vec<DiscoveredPlace>>,
}

/// A net from the eST-Miner, with places that only differ in self-loops merged (their non-loop
/// arcs are the same, their self-loops are joined), as the eST-Miner of the paper returns them
struct Level {
    net: Net,
    /// For each merged place, the places it was merged from
    parts: HashMap<usize, Vec<DiscoveredPlace>>,
}

impl Level {
    fn new(acts: &[usize], places: &[DiscoveredPlace], id_of: &HashMap<&str, usize>) -> Self {
        let mut groups: BTreeMap<(Vec<String>, Vec<String>), Vec<DiscoveredPlace>> =
            BTreeMap::new();
        for dp in places {
            let only = |a: &[String], b: &[String]| -> Vec<String> {
                a.iter().filter(|x| !b.contains(x)).cloned().collect()
            };
            groups
                .entry((only(&dp.inputs, &dp.outputs), only(&dp.outputs, &dp.inputs)))
                .or_default()
                .push(dp.clone());
        }
        let merged: Vec<DiscoveredPlace> = groups
            .values()
            .map(|members| {
                let union = |side: fn(&DiscoveredPlace) -> &Vec<String>| -> Vec<String> {
                    members
                        .iter()
                        .flat_map(|m| side(m).iter().cloned())
                        .collect::<BTreeSet<_>>()
                        .into_iter()
                        .collect()
                };
                DiscoveredPlace {
                    inputs: union(|m| &m.inputs),
                    outputs: union(|m| &m.outputs),
                }
            })
            .collect();
        let (net, ids) = Net::from_est(acts, &merged, id_of);
        let parts = ids
            .into_iter()
            .zip(groups.into_values())
            .filter(|(_, members)| members.len() > 1)
            .collect();
        Level { net, parts }
    }
}

/// A candidate place with its place projection log
struct Candidate {
    place: usize,
    looping: BTreeSet<usize>,
    /// Projected traces (activity ids) with their counts, sorted
    projection: BTreeMap<Vec<usize>, u64>,
}

impl Refiner<'_, '_> {
    fn describe(&self, net: &Net, p: usize) -> DiscoveredPlace {
        let name = |t: usize| match net.label[t] {
            Some(a) => self.labels[a].clone(),
            None if t == net.start => START_ACTIVITY.to_string(),
            None => END_ACTIVITY.to_string(),
        };
        let mut inputs: Vec<String> = net.producers(p).into_iter().map(name).collect();
        let mut outputs: Vec<String> = net.consumers(p).into_iter().map(name).collect();
        inputs.sort();
        outputs.sort();
        DiscoveredPlace { inputs, outputs }
    }

    /// Replace the candidate places of `net`, a net from the eST-Miner on `log`, by nets
    /// discovered on their projection logs
    ///
    /// `parts` gives, for places merged from several places of the eST-Miner that only differ in
    /// self-loops, these places. If projecting a merged place does not improve it, it is split
    /// into them (partitioning its looping transitions, Sec. 4.3), and they are projected.
    fn refine(
        &mut self,
        net: &mut Net,
        parts: &HashMap<usize, Vec<DiscoveredPlace>>,
        log: &[(Vec<usize>, u64)],
        depth: usize,
    ) -> Result<(), EstError> {
        self.ctl.check()?;
        if depth >= self.options.max_recursion {
            return Ok(());
        }
        let Some(trans) = net.unique_transitions() else {
            return Ok(());
        };
        let Some(sequences) = log
            .iter()
            .map(|(t, w)| net.firing_sequence(t, &trans).map(|s| (s, *w)))
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(());
        };
        let merges = if self.options.merge_k_loops {
            self.merge_k_loops(net, &sequences)
        } else {
            Vec::new()
        };
        let mut chosen: Vec<(usize, Net)> = Vec::new();
        // Looping transitions of the places chosen for replacement
        let mut taken: BTreeSet<usize> = BTreeSet::new();
        let mut unimproved: Vec<usize> = Vec::new();
        for c in self.candidates(net, &sequences, None) {
            let replaced = if c.looping.is_disjoint(&taken) {
                self.attempt(net, &c, log, depth)?
            } else {
                None
            };
            match replaced {
                Some(sub) => {
                    taken.extend(c.looping.iter().copied());
                    chosen.push((c.place, sub));
                }
                None if parts.contains_key(&c.place) => unimproved.push(c.place),
                None => {}
            }
        }
        // Partition the looping transitions of merged places that were not replaced
        for p in unimproved {
            let (producers, consumers) = (net.producers(p), net.consumers(p));
            let resolve = |n: &str| {
                self.labels
                    .iter()
                    .position(|l| l == n)
                    .and_then(|a| trans.get(&a))
                    .copied()
            };
            let split: Vec<usize> = parts[&p]
                .iter()
                .map(|dp| net.add_discovered(dp, &resolve))
                .collect();
            net.remove_place(p);
            let mut replaced: BTreeSet<usize> = BTreeSet::new();
            for c in self.candidates(net, &sequences, Some(&split)) {
                if !c.looping.is_disjoint(&taken) {
                    continue;
                }
                if let Some(sub) = self.attempt(net, &c, log, depth)? {
                    taken.extend(c.looping.iter().copied());
                    chosen.push((c.place, sub));
                    replaced.insert(c.place);
                }
            }
            let rest: Vec<usize> = split
                .iter()
                .copied()
                .filter(|q| !replaced.contains(q))
                .collect();
            if replaced.is_empty() {
                // Nothing gained: keep the merged place
                for q in rest {
                    net.remove_place(q);
                }
                net.revive_place(p, &producers, &consumers);
            } else {
                // The replaced parts and one place with the looping transitions none of them
                // covers form a partition of the looping transitions of `p`; the other parts
                // overlap the replaced ones and are dropped
                let looping: BTreeSet<usize> =
                    producers.intersection(&consumers).copied().collect();
                let covered: BTreeSet<usize> = replaced
                    .iter()
                    .flat_map(|&q| {
                        net.producers(q)
                            .intersection(&net.consumers(q))
                            .copied()
                            .collect::<Vec<_>>()
                    })
                    .collect();
                for q in rest {
                    net.remove_place(q);
                }
                let left: BTreeSet<usize> = looping.difference(&covered).copied().collect();
                if !left.is_empty() {
                    let block = net.add_place();
                    let keep = |arcs: &BTreeSet<usize>| -> BTreeSet<usize> {
                        arcs.iter()
                            .copied()
                            .filter(|t| !looping.contains(t) || left.contains(t))
                            .collect()
                    };
                    net.revive_place(block, &keep(&producers), &keep(&consumers));
                    for c in self.candidates(net, &sequences, Some(&[block])) {
                        if c.looping.is_disjoint(&taken) {
                            if let Some(sub) = self.attempt(net, &c, log, depth)? {
                                taken.extend(c.looping.iter().copied());
                                chosen.push((c.place, sub));
                            }
                        }
                    }
                }
            }
        }
        // A merged k-loop is only kept if its place is replaced: the merged place allows more
        // behavior than the loop it replaces
        for merge in merges.into_iter().rev() {
            if chosen.iter().any(|(p, _)| *p == merge.place) {
                self.merged.push(merge.described);
            } else {
                net.remove_place(merge.place);
                for (p, producers, consumers) in &merge.members {
                    net.revive_place(*p, producers, consumers);
                }
            }
        }
        for (p, sub) in chosen {
            net.replace(p, &sub);
        }
        Ok(())
    }

    /// Discover the net replacing candidate `c` of `net` (recursively), if it improves on `c`
    fn attempt(
        &mut self,
        net: &Net,
        c: &Candidate,
        log: &[(Vec<usize>, u64)],
        depth: usize,
    ) -> Result<Option<Net>, EstError> {
        let empty = c.projection.get(&Vec::new()).copied().unwrap_or(0);
        let nonempty: Vec<(Vec<usize>, u64)> = c
            .projection
            .iter()
            .filter(|(t, _)| !t.is_empty())
            .map(|(t, w)| (t.clone(), *w))
            .collect();
        if nonempty.is_empty() {
            return Ok(None);
        }
        // No progress: the same log again
        if empty == 0 && depth > 0 && nonempty == log {
            return Ok(None);
        }
        let Level {
            net: mut sub,
            parts,
        } = self.mine(&nonempty)?;
        let sub_places = sub.size().0 - 2;
        self.refine(&mut sub, &parts, &nonempty, depth + 1)?;
        // No improvement: the subnet is a flower over the looping activities again
        if sub.is_flower() {
            return Ok(None);
        }
        if empty > 0 {
            sub.add_skip();
        }
        self.replaced.push(ReplacedPlace {
            depth,
            place: self.describe(net, c.place),
            looping: c
                .looping
                .iter()
                .map(|&t| self.labels[net.label[t].unwrap()].clone())
                .collect(),
            projected_traces: c.projection.values().sum(),
            empty_traces: empty,
            subnet_places: sub_places,
        });
        Ok(Some(sub))
    }

    /// Candidate places (among `only`, if given) and their projection logs
    fn candidates(
        &self,
        net: &Net,
        sequences: &[(Vec<usize>, u64)],
        only: Option<&[usize]>,
    ) -> Vec<Candidate> {
        let mut out = Vec::new();
        for p in net.places() {
            if net.initial.contains(&p)
                || net.fin.contains(&p)
                || only.is_some_and(|o| !o.contains(&p))
            {
                continue;
            }
            let producers = net.producers(p);
            let looping: BTreeSet<usize> =
                net.consumers(p).intersection(&producers).copied().collect();
            if looping.is_empty() || looping.iter().any(|&t| net.label[t].is_none()) {
                continue;
            }
            if let Some(projection) = project(net, p, &looping, sequences) {
                out.push(Candidate {
                    place: p,
                    looping,
                    projection,
                });
            }
        }
        out
    }

    /// Mine a subnet on `log` (activity ids of the run) with the eST-Miner
    fn mine(&self, log: &[(Vec<usize>, u64)]) -> Result<Level, EstError> {
        let acts: BTreeSet<usize> = log.iter().flat_map(|(t, _)| t.iter().copied()).collect();
        let acts: Vec<usize> = acts.into_iter().collect();
        let sub_labels: Vec<String> = acts.iter().map(|&a| self.labels[a].clone()).collect();
        let local: HashMap<usize, usize> = acts.iter().enumerate().map(|(i, &a)| (a, i)).collect();
        let sub_log = ActivityLog::new(
            acts.len(),
            log.iter()
                .map(|(t, w)| (t.iter().map(|a| local[a]).collect(), *w)),
        );
        let result = mine_sequences(&sub_labels, &sub_log, &self.config, self.ctl, false)?;
        let id_of: HashMap<&str, usize> =
            acts.iter().map(|&a| (self.labels[a].as_str(), a)).collect();
        Ok(Level::new(&acts, &result.places, &id_of))
    }

    /// Merge the places of loops over several places (k-loops, Def. 4.1) into one place each,
    /// shortest loops first, as long as the merged place is safe and fitting on the log
    ///
    /// Returns the merges, so that they can be undone.
    fn merge_k_loops(&self, net: &mut Net, sequences: &[(Vec<usize>, u64)]) -> Vec<Merge> {
        let mut merges = Vec::new();
        loop {
            let places: Vec<usize> = net
                .places()
                .filter(|p| !net.initial.contains(p) && !net.fin.contains(p))
                .collect();
            let index: HashMap<usize, usize> =
                places.iter().enumerate().map(|(i, &p)| (p, i)).collect();
            let mut succ: Vec<BTreeSet<usize>> = vec![BTreeSet::new(); places.len()];
            for t in net.transitions() {
                for q in &net.pre[t] {
                    for r in &net.post[t] {
                        if let (Some(&i), Some(&j)) = (index.get(q), index.get(r)) {
                            if i != j {
                                succ[i].insert(j);
                            }
                        }
                    }
                }
            }
            let mut merged_one = false;
            for cycle in simple_cycles(&succ, MAX_K_LOOP_PLACES) {
                let members: Vec<usize> = cycle.iter().map(|&i| places[i]).collect();
                let merged = net.add_place();
                let producers: BTreeSet<usize> =
                    members.iter().flat_map(|&p| net.producers(p)).collect();
                let consumers: BTreeSet<usize> =
                    members.iter().flat_map(|&p| net.consumers(p)).collect();
                for &t in &producers {
                    net.post[t].insert(merged);
                }
                for &t in &consumers {
                    net.pre[t].insert(merged);
                }
                if sequences
                    .iter()
                    .all(|(s, _)| net.safe_tokens(merged, s).is_some())
                {
                    let described = members.iter().map(|&p| self.describe(net, p)).collect();
                    let members: Vec<(usize, BTreeSet<usize>, BTreeSet<usize>)> = members
                        .iter()
                        .map(|&p| (p, net.producers(p), net.consumers(p)))
                        .collect();
                    for (p, _, _) in &members {
                        net.remove_place(*p);
                    }
                    merges.push(Merge {
                        place: merged,
                        members,
                        described,
                    });
                    merged_one = true;
                    break;
                }
                net.remove_place(merged);
            }
            if !merged_one {
                return merges;
            }
        }
    }
}

/// Places of a k-loop merged into one
struct Merge {
    place: usize,
    /// The merged places, with their producers and consumers
    members: Vec<(usize, BTreeSet<usize>, BTreeSet<usize>)>,
    described: Vec<DiscoveredPlace>,
}

/// The largest number of places of a k-loop that is merged
const MAX_K_LOOP_PLACES: usize = 4;

/// The place projection log of `p` with looping transitions `looping` (Def. 4.3), if `p` is
/// safe and fitting on all `sequences`
fn project(
    net: &Net,
    p: usize,
    looping: &BTreeSet<usize>,
    sequences: &[(Vec<usize>, u64)],
) -> Option<BTreeMap<Vec<usize>, u64>> {
    let mut projection: BTreeMap<Vec<usize>, u64> = BTreeMap::new();
    for (seq, w) in sequences {
        let tokens = net.safe_tokens(p, seq)?;
        let mut current: Option<Vec<usize>> = None;
        let mut before = 0;
        for (&t, &now) in seq.iter().zip(&tokens) {
            match (before, now) {
                // A token is produced: a new part starts after this transition
                (0, 1) => current = Some(Vec::new()),
                // The token stays: looping transitions fired in this part
                (1, 1) => {
                    if looping.contains(&t) {
                        current
                            .as_mut()
                            .expect("a part is open")
                            .push(net.label[t].expect("looping transitions are visible"));
                    }
                }
                // The token is consumed: the part ends
                (1, 0) => {
                    *projection
                        .entry(current.take().expect("a part is open"))
                        .or_default() += w
                }
                _ => {}
            }
            before = now;
        }
    }
    Some(projection)
}

/// The simple cycles of a graph given by successor sets, with at least two and at most `max`
/// nodes, each starting at its smallest node; shorter cycles first, then by their nodes
fn simple_cycles(succ: &[BTreeSet<usize>], max: usize) -> Vec<Vec<usize>> {
    fn extend(
        succ: &[BTreeSet<usize>],
        max: usize,
        path: &mut Vec<usize>,
        out: &mut Vec<Vec<usize>>,
    ) {
        let start = path[0];
        let last = *path.last().unwrap();
        for &next in &succ[last] {
            if next == start && path.len() >= 2 {
                out.push(path.clone());
            } else if next > start && !path.contains(&next) && path.len() < max {
                path.push(next);
                extend(succ, max, path, out);
                path.pop();
            }
        }
    }
    let mut out = Vec::new();
    for start in 0..succ.len() {
        extend(succ, max, &mut vec![start], &mut out);
    }
    out.sort_by(|a, b| a.len().cmp(&b.len()).then_with(|| a.cmp(b)));
    out
}
