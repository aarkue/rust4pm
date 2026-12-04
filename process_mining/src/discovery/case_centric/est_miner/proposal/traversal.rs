//! Breadth-first and depth-first traversal of the candidate tree (the PEC cycle)
//!
//! Evaluating a candidate only depends on the candidate and the log, so candidates are
//! evaluated in parallel. Composition depends on the order of the places, so it always runs
//! sequentially, in a canonical order that does not depend on the number of threads:
//! - breadth-first: level by level, and within a level in the order the parents' children were
//!   generated,
//! - depth-first: tree by tree (in root order), and within a tree in pre-order.
//!
//! The same places are therefore proposed in the same order with or without parallelism, and
//! the result is identical.
//!
//! The traversal never depends on the decisions of the composers, only on whether they ask to
//! stop. So one traversal can feed several compositions ([`Compositions`]), each getting the
//! same places as in a traversal of its own, until it stops.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

use rayon::prelude::*;

use crate::utils::control::{Cancelled, Control};

use super::super::place::Place;
use super::super::{
    composition::{Candidate, ComposeContext, Composition},
    evaluation::{evaluate_place_with, PlaceEvaluation, Trajectory},
    log::{EstLog, VariantReplay},
    stats::StopReason,
    uniwired::DirectlyFollows,
};
use super::tree::{CandidateTree, Node, NodeStatus};

/// How and when the search of a composition ended, and what the traversal had done until then
#[derive(Debug, Clone, Copy)]
pub(crate) struct SearchEnd {
    pub(crate) reason: StopReason,
    pub(crate) at: Instant,
    pub(crate) visited: u64,
    pub(crate) evaluated: u64,
    pub(crate) inherited_overfed: u64,
    pub(crate) variant_replays: u64,
    pub(crate) fitting: u64,
    pub(crate) interest_pruned: u64,
    pub(crate) excluded: u64,
}

impl SearchEnd {
    fn now(reason: StopReason, counters: &Counters, tree: &CandidateTree) -> Self {
        SearchEnd {
            reason,
            at: Instant::now(),
            visited: counters.visited.load(Ordering::Relaxed),
            evaluated: counters.evaluated.load(Ordering::Relaxed),
            inherited_overfed: counters.inherited_overfed.load(Ordering::Relaxed),
            variant_replays: counters.variant_replays.load(Ordering::Relaxed),
            fitting: counters.fitting.load(Ordering::Relaxed),
            interest_pruned: tree.interest_pruned(),
            excluded: counters.excluded.load(Ordering::Relaxed),
        }
    }
}

/// A composition fed by the traversal
#[derive(Debug)]
pub(crate) struct Target<'a, const W: usize> {
    pub(crate) composition: Composition<'a, W>,
    /// Additional rounds of re-evaluating deferred places after the last level (breadth-first)
    pub(crate) extra_depth: usize,
    /// Set once its search has ended
    pub(crate) end: Option<SearchEnd>,
}

/// The compositions fed by one traversal
///
/// Every composition gets the fitting places in the same order until it asks to stop; the
/// traversal ends when all have stopped.
#[derive(Debug)]
pub(crate) struct Compositions<'a, const W: usize> {
    pub(crate) targets: Vec<Target<'a, W>>,
    /// If set, the fitting places of a level are proposed together at its end, by decreasing
    /// directly-follows score (breadth-first)
    order: Option<DirectlyFollows>,
    /// The fitting places of the current level, if ordered
    pending: Vec<Candidate<W>>,
    /// Skip candidates every composition excludes (disabled only to test that this does not
    /// change the result)
    pub(crate) prune: bool,
}

impl<'a, const W: usize> Compositions<'a, W> {
    /// Feed `compositions`, each with its number of extra rounds
    pub(crate) fn new(compositions: impl IntoIterator<Item = (Composition<'a, W>, usize)>) -> Self {
        Compositions {
            targets: compositions
                .into_iter()
                .map(|(composition, extra_depth)| Target {
                    composition,
                    extra_depth,
                    end: None,
                })
                .collect(),
            order: None,
            pending: Vec::new(),
            prune: true,
        }
    }

    /// Propose the fitting places of each level together at its end, by decreasing score
    pub(crate) fn ordered_by(mut self, df: DirectlyFollows) -> Self {
        self.order = Some(df);
        self
    }

    /// Whether every composition still searching would reject `place` and its whole subtree
    fn excludes(&self, place: &Place<W>) -> bool {
        self.prune
            && self.live() > 0
            && self
                .targets
                .iter()
                .filter(|t| t.end.is_none())
                .all(|t| t.composition.excludes(place))
    }

    /// Keep the nodes of `nodes` that are not excluded, counting the others
    fn retain_admitted<T>(
        &self,
        nodes: &mut Vec<T>,
        place: impl Fn(&T) -> &Place<W>,
        counters: &Counters,
    ) {
        let before = nodes.len();
        nodes.retain(|n| !self.excludes(place(n)));
        counters
            .excluded
            .fetch_add((before - nodes.len()) as u64, Ordering::Relaxed);
    }

    /// End a level: propose its fitting places by decreasing score, if ordered; false if no
    /// composition is left
    fn end_level(
        &mut self,
        ctx: &ComposeContext,
        counters: &Counters,
        tree: &CandidateTree,
    ) -> bool {
        let Some(df) = self.order.take() else {
            return self.live() > 0;
        };
        let mut pending = std::mem::take(&mut self.pending);
        pending.sort_by(|p, q| df.higher_first(&p.place, &q.place));
        let mut live = self.live() > 0;
        for cand in pending {
            live = self.propose_now(cand, ctx, counters, tree);
            if !live {
                break;
            }
        }
        self.order = Some(df);
        live
    }

    fn live(&self) -> usize {
        self.targets.iter().filter(|t| t.end.is_none()).count()
    }

    /// Propose `cand` to every composition still searching (or keep it until the end of the
    /// level, if ordered); false if none is left
    fn propose(
        &mut self,
        cand: Candidate<W>,
        ctx: &ComposeContext,
        counters: &Counters,
        tree: &CandidateTree,
    ) -> bool {
        if self.order.is_some() {
            self.pending.push(cand);
            return self.live() > 0;
        }
        self.propose_now(cand, ctx, counters, tree)
    }

    fn propose_now(
        &mut self,
        cand: Candidate<W>,
        ctx: &ComposeContext,
        counters: &Counters,
        tree: &CandidateTree,
    ) -> bool {
        let mut left = self.live();
        let mut cand = Some(cand);
        for t in self.targets.iter_mut().filter(|t| t.end.is_none()) {
            left -= 1;
            let c = if left == 0 { cand.take() } else { cand.clone() };
            t.composition.propose(c.expect("proposed once"), ctx);
            if t.composition.should_stop() {
                t.end = Some(SearchEnd::now(StopReason::PrecisionReached, counters, tree));
            }
        }
        self.live() > 0
    }

    /// Revisit the deferred places of every composition still searching; false if none is left
    fn revisit(&mut self, ctx: &ComposeContext, counters: &Counters, tree: &CandidateTree) -> bool {
        for t in self.targets.iter_mut().filter(|t| t.end.is_none()) {
            t.composition.revisit(ctx);
            if t.composition.should_stop() {
                t.end = Some(SearchEnd::now(StopReason::PrecisionReached, counters, tree));
            }
        }
        self.live() > 0
    }

    /// End the search of the compositions still searching with `reason`; if the traversal was
    /// exhausted at `level` (breadth-first), they first get their extra rounds
    fn finish(
        &mut self,
        reason: StopReason,
        level: Option<usize>,
        counters: &Counters,
        tree: &CandidateTree,
        ctl: &Control<'_>,
    ) -> Result<(), Cancelled> {
        for t in self.targets.iter_mut().filter(|t| t.end.is_none()) {
            let mut r = reason;
            if let (StopReason::Exhausted, Some(level)) = (reason, level) {
                for k in 1..=t.extra_depth {
                    ctl.check()?;
                    t.composition.revisit(&ComposeContext { depth: level + k });
                    if t.composition.should_stop() {
                        r = StopReason::PrecisionReached;
                        break;
                    }
                }
            }
            t.end = Some(SearchEnd::now(r, counters, tree));
        }
        Ok(())
    }
}

/// In depth-first traversal, subtrees of nodes up to this depth are explored in parallel
const PAR_SPLIT_DEPTH: usize = 3;
/// In breadth-first traversal, the frontier is evaluated in chunks of this many nodes to bound
/// the memory held by evaluations
const BFS_CHUNK: usize = 1 << 14;
/// In breadth-first traversal, the next level is generated from this many parents at a time
const PARENT_CHUNK: usize = 256;

/// Settings of a traversal
#[derive(Debug, Clone, Copy)]
pub(crate) struct SearchSettings {
    /// Noise threshold
    pub(crate) tau: f64,
    /// Evaluate in parallel
    pub(crate) parallel: bool,
    /// Soft time limit
    pub(crate) deadline: Option<Instant>,
}

/// Counters of the traversal (shared between threads)
#[derive(Debug, Default)]
pub(crate) struct Counters {
    /// Candidates visited
    pub(crate) visited: AtomicU64,
    /// Candidates replayed on the log
    pub(crate) evaluated: AtomicU64,
    /// Candidates known to be overfed from their parent, not replayed
    pub(crate) inherited_overfed: AtomicU64,
    /// Fitting candidates
    pub(crate) fitting: AtomicU64,
    /// Variants replayed on candidates
    pub(crate) variant_replays: AtomicU64,
    /// Candidates skipped with their subtrees because every composition excludes them
    pub(crate) excluded: AtomicU64,
}

fn past(deadline: Option<Instant>) -> bool {
    deadline.is_some_and(|d| Instant::now() >= d)
}

/// Visit a node: evaluate it unless its status is inherited
///
/// Variants are replayed with `replay`, see [`evaluate_place_with`].
fn visit<const W: usize, L: EstLog<W> + ?Sized>(
    log: &L,
    node: &Node<W>,
    tau: f64,
    counters: &Counters,
    replay: impl FnMut(usize) -> VariantReplay,
) -> (NodeStatus, Option<PlaceEvaluation>) {
    counters.visited.fetch_add(1, Ordering::Relaxed);
    if node.known_overfed {
        counters.inherited_overfed.fetch_add(1, Ordering::Relaxed);
        return (
            NodeStatus {
                underfed: false,
                overfed: true,
            },
            None,
        );
    }
    counters.evaluated.fetch_add(1, Ordering::Relaxed);
    let e = evaluate_place_with(log, &node.place, tau, replay);
    counters
        .variant_replays
        .fetch_add(e.replayed as u64, Ordering::Relaxed);
    let status = NodeStatus {
        underfed: e.underfed,
        overfed: e.overfed,
    };
    if e.fitting {
        counters.fitting.fetch_add(1, Ordering::Relaxed);
        (status, Some(e))
    } else {
        (status, None)
    }
}

fn map_ordered<T: Sync, R: Send>(
    items: &[T],
    parallel: bool,
    f: impl Fn(&T) -> R + Sync + Send,
) -> Vec<R> {
    if parallel {
        items.par_iter().map(f).collect()
    } else {
        items.iter().map(f).collect()
    }
}

/// What happened when a chunk of candidates was processed
enum ChunkOutcome {
    /// All candidates were evaluated and composed
    Done,
    /// The search has to stop
    Stop(StopReason),
}

/// Evaluate `chunk` (in parallel), propose its fitting places in order, and keep the nodes that
/// may have children in `expandable`
///
/// Each node comes with the index of its parent's trajectory in `trajectories`; a node with a
/// trajectory is replayed incrementally on its parent's events (see [`Trajectory`]).
#[allow(clippy::too_many_arguments)]
fn process_chunk<const W: usize, L: EstLog<W> + ?Sized>(
    log: &L,
    tree: &CandidateTree,
    chunk: &[(Node<W>, u32)],
    trajectories: &[Option<Trajectory<'_, W>>],
    level: usize,
    settings: &SearchSettings,
    targets: &mut Compositions<'_, W>,
    counters: &Counters,
    ctl: &Control<'_>,
    expandable: &mut Vec<(Node<W>, NodeStatus)>,
) -> Result<ChunkOutcome, Cancelled> {
    ctl.check()?;
    if past(settings.deadline) {
        return Ok(ChunkOutcome::Stop(StopReason::TimeLimit));
    }
    // The deadline and cancellation are checked per candidate, since a chunk can take long on
    // large logs. Candidates skipped this way end the search.
    let stop = AtomicBool::new(false);
    let visited = map_ordered(chunk, settings.parallel, |(n, p)| {
        if stop.load(Ordering::Relaxed) {
            return None;
        }
        if ctl.is_cancelled() || past(settings.deadline) {
            stop.store(true, Ordering::Relaxed);
            return None;
        }
        Some(
            match trajectories.get(*p as usize).and_then(Option::as_ref) {
                Some(t) => visit(log, n, settings.tau, counters, t.replayer(log, &n.place)),
                None => visit(log, n, settings.tau, counters, |v| log.replay(v, &n.place)),
            },
        )
    });
    let ctx = ComposeContext { depth: level };
    let interrupted = stop.load(Ordering::Relaxed);
    for ((node, _), v) in chunk.iter().zip(visited) {
        let Some((status, eval)) = v else { continue };
        if !interrupted && tree.may_have_children(node, &status) {
            expandable.push((*node, status));
        }
        if let Some(eval) = eval {
            let cand = Candidate {
                place: node.place,
                eval,
            };
            if !targets.propose(cand, &ctx, counters, tree) {
                return Ok(ChunkOutcome::Stop(StopReason::PrecisionReached));
            }
        }
    }
    if interrupted {
        ctl.check()?;
        return Ok(ChunkOutcome::Stop(StopReason::TimeLimit));
    }
    Ok(ChunkOutcome::Done)
}

/// Breadth-first traversal, level by level across all trees
///
/// Only the evaluated nodes that may have children are kept from one level to the next; the
/// next level is generated from them in chunks while it is evaluated, so the (much larger)
/// complete next level is never held in memory. The parents of a chunk get (lazily built)
/// trajectories, so that their children are replayed incrementally.
pub(crate) fn run_bfs<const W: usize, L: EstLog<W> + ?Sized>(
    log: &L,
    tree: &CandidateTree,
    settings: &SearchSettings,
    targets: &mut Compositions<'_, W>,
    counters: &Counters,
    ctl: &Control<'_>,
) -> Result<(), Cancelled> {
    let mut level = 2;
    let mut parents: Vec<(Node<W>, NodeStatus)> = Vec::new();
    // Roots have no parent
    let mut roots: Vec<(Node<W>, u32)> = tree.roots().into_iter().map(|r| (r, u32::MAX)).collect();
    targets.retain_admitted(&mut roots, |(n, _)| &n.place, counters);
    let mut reason = StopReason::Exhausted;
    'search: {
        if roots.is_empty() {
            break 'search;
        }
        for chunk in roots.chunks(BFS_CHUNK) {
            let outcome = process_chunk(
                log,
                tree,
                chunk,
                &[],
                level,
                settings,
                targets,
                counters,
                ctl,
                &mut parents,
            )?;
            if let ChunkOutcome::Stop(r) = outcome {
                reason = r;
                break 'search;
            }
        }
        drop(roots);
        if !targets.end_level(&ComposeContext { depth: level }, counters, tree) {
            break 'search;
        }
        loop {
            ctl.progress("Traversing candidate tree levels", level as u64 - 1, None);
            level += 1;
            // Revisit deferred places whenever a new level is reached
            if !targets.revisit(&ComposeContext { depth: level }, counters, tree) {
                break 'search;
            }
            // Places selected since may exclude parents with all their children
            targets.retain_admitted(&mut parents, |(n, _)| &n.place, counters);
            let mut next: Vec<(Node<W>, NodeStatus)> = Vec::new();
            let mut any = false;
            for parent_chunk in parents.chunks(PARENT_CHUNK) {
                let mut children: Vec<(Node<W>, u32)> =
                    map_ordered(parent_chunk, settings.parallel, |(n, s)| {
                        tree.children(n, s)
                    })
                    .into_iter()
                    .enumerate()
                    .flat_map(|(p, cs)| cs.into_iter().map(move |c| (c, p as u32)))
                    .collect();
                targets.retain_admitted(&mut children, |(n, _)| &n.place, counters);
                any |= !children.is_empty();
                let trajectories: Vec<Option<Trajectory<'_, W>>> = parent_chunk
                    .iter()
                    .map(|(n, _)| Trajectory::of_place(log, &n.place))
                    .collect();
                for chunk in children.chunks(BFS_CHUNK) {
                    let outcome = process_chunk(
                        log,
                        tree,
                        chunk,
                        &trajectories,
                        level,
                        settings,
                        targets,
                        counters,
                        ctl,
                        &mut next,
                    )?;
                    if let ChunkOutcome::Stop(r) = outcome {
                        reason = r;
                        break 'search;
                    }
                }
            }
            if !targets.end_level(&ComposeContext { depth: level }, counters, tree) {
                break 'search;
            }
            if !any {
                // No candidates on this level: the traversal is exhausted
                break;
            }
            parents = next;
        }
    }
    // Places of a level interrupted by the time limit
    targets.end_level(&ComposeContext { depth: level }, counters, tree);
    targets.finish(reason, Some(level), counters, tree, ctl)
}

/// Depth-first traversal of the subtree rooted in `node`, appending its fitting places to `out`
/// in pre-order
///
/// `parent` is the parent's trajectory, if known: then `node` is replayed incrementally on the
/// parent's events (see [`Trajectory`]), and passes its own trajectory to its children.
#[allow(clippy::too_many_arguments)]
fn dfs_subtree<const W: usize, L: EstLog<W> + ?Sized>(
    log: &L,
    tree: &CandidateTree,
    node: &Node<W>,
    parent: Option<&Trajectory<'_, W>>,
    settings: &SearchSettings,
    counters: &Counters,
    stop: &AtomicBool,
    ctl: &Control<'_>,
    out: &mut Vec<Candidate<W>>,
) {
    if stop.load(Ordering::Relaxed) {
        return;
    }
    if ctl.is_cancelled() || past(settings.deadline) {
        stop.store(true, Ordering::Relaxed);
        return;
    }
    let (status, eval) = match parent {
        Some(pt) => visit(
            log,
            node,
            settings.tau,
            counters,
            pt.replayer(log, &node.place),
        ),
        None => visit(log, node, settings.tau, counters, |v| {
            log.replay(v, &node.place)
        }),
    };
    if let Some(eval) = eval {
        out.push(Candidate {
            place: node.place,
            eval,
        });
    }
    let children = tree.children(node, &status);
    if children.is_empty() {
        return;
    }
    let trajectory = match parent {
        Some(pt) => Some(pt.child(log, &node.place)),
        None => Trajectory::of_place(log, &node.place),
    };
    let own = trajectory.as_ref();
    if settings.parallel && node.place.depth() <= PAR_SPLIT_DEPTH && children.len() > 1 {
        // Subtrees in parallel, each into its own buffer, concatenated in child order
        let parts: Vec<Vec<Candidate<W>>> = children
            .par_iter()
            .map(|c| {
                let mut part = Vec::new();
                dfs_subtree(log, tree, c, own, settings, counters, stop, ctl, &mut part);
                part
            })
            .collect();
        for part in parts {
            out.extend(part);
        }
    } else {
        for c in &children {
            dfs_subtree(log, tree, c, own, settings, counters, stop, ctl, out);
        }
    }
}

/// Depth-first traversal, one tree after the other
///
/// Trees are explored in parallel windows; the fitting places of a window are composed in root
/// order, then in pre-order.
pub(crate) fn run_dfs<const W: usize, L: EstLog<W> + ?Sized>(
    log: &L,
    tree: &CandidateTree,
    settings: &SearchSettings,
    targets: &mut Compositions<'_, W>,
    counters: &Counters,
    ctl: &Control<'_>,
) -> Result<(), Cancelled> {
    let reason = dfs_windows(log, tree, settings, targets, counters, ctl)?;
    targets.finish(reason, None, counters, tree, ctl)
}

fn dfs_windows<const W: usize, L: EstLog<W> + ?Sized>(
    log: &L,
    tree: &CandidateTree,
    settings: &SearchSettings,
    targets: &mut Compositions<'_, W>,
    counters: &Counters,
    ctl: &Control<'_>,
) -> Result<StopReason, Cancelled> {
    let roots = tree.roots();
    let window = if settings.parallel {
        (rayon::current_num_threads() * 2).max(1)
    } else {
        1
    };
    let stop = AtomicBool::new(false);
    let mut done = 0;
    for chunk in roots.chunks(window) {
        ctl.check()?;
        if past(settings.deadline) {
            return Ok(StopReason::TimeLimit);
        }
        let results = map_ordered(chunk, settings.parallel, |r| {
            let mut out = Vec::new();
            dfs_subtree(log, tree, r, None, settings, counters, &stop, ctl, &mut out);
            out
        });
        ctl.check()?;
        for cand in results.into_iter().flatten() {
            let ctx = ComposeContext {
                depth: cand.place.depth(),
            };
            if !targets.propose(cand, &ctx, counters, tree) {
                return Ok(StopReason::PrecisionReached);
            }
        }
        if stop.load(Ordering::Relaxed) {
            return Ok(StopReason::TimeLimit);
        }
        done += chunk.len();
        ctl.progress(
            "Traversing candidate trees",
            done as u64,
            Some(roots.len() as u64),
        );
    }
    Ok(StopReason::Exhausted)
}
