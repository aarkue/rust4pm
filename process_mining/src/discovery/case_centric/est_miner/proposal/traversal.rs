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

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

use rayon::prelude::*;

use crate::utils::control::{Cancelled, Control};

use super::super::{
    composition::{Candidate, ComposeContext, Composition},
    evaluation::{evaluate_place, PlaceEvaluation},
    log::EstLog,
    stats::StopReason,
};
use super::tree::{CandidateTree, Node, NodeStatus};

/// In depth-first traversal, subtrees of nodes up to this depth are explored in parallel
const PAR_SPLIT_DEPTH: usize = 3;
/// In breadth-first traversal, the frontier is evaluated in chunks of this many nodes to bound
/// the memory held by evaluations
const BFS_CHUNK: usize = 1 << 14;

/// Settings of a traversal
#[derive(Debug, Clone, Copy)]
pub(crate) struct SearchSettings {
    /// Noise threshold
    pub(crate) tau: f64,
    /// Evaluate in parallel
    pub(crate) parallel: bool,
    /// Soft time limit
    pub(crate) deadline: Option<Instant>,
    /// Additional rounds of re-evaluating deferred places after the last level
    pub(crate) extra_depth: usize,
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
}

fn past(deadline: Option<Instant>) -> bool {
    deadline.is_some_and(|d| Instant::now() >= d)
}

/// Visit a node: evaluate it unless its status is inherited
fn visit<const W: usize, L: EstLog<W> + ?Sized>(
    log: &L,
    node: &Node<W>,
    tau: f64,
    counters: &Counters,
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
    let e = evaluate_place(log, &node.place, tau);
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

/// Breadth-first traversal, level by level across all trees
pub(crate) fn run_bfs<const W: usize, L: EstLog<W> + ?Sized>(
    log: &L,
    tree: &CandidateTree,
    settings: &SearchSettings,
    composition: &mut Composition<'_, W>,
    counters: &Counters,
    ctl: &Control<'_>,
) -> Result<StopReason, Cancelled> {
    let mut frontier = tree.roots();
    let mut level = 2;
    let mut reason = StopReason::Exhausted;
    'levels: while !frontier.is_empty() {
        let mut next: Vec<Node<W>> = Vec::new();
        for chunk in frontier.chunks(BFS_CHUNK) {
            ctl.check()?;
            if past(settings.deadline) {
                reason = StopReason::TimeLimit;
                break 'levels;
            }
            // The deadline and cancellation are checked per candidate, since a chunk can take
            // long on large logs. Candidates skipped this way end the search.
            let stop = AtomicBool::new(false);
            let visited = map_ordered(chunk, settings.parallel, |n| {
                if stop.load(Ordering::Relaxed) {
                    return None;
                }
                if ctl.is_cancelled() || past(settings.deadline) {
                    stop.store(true, Ordering::Relaxed);
                    return None;
                }
                Some(visit(log, n, settings.tau, counters))
            });
            let ctx = ComposeContext { depth: level };
            let interrupted = stop.load(Ordering::Relaxed);
            // Keep the statuses for the children, move the evaluations into the candidates
            let statuses: Vec<Option<NodeStatus>> = visited
                .iter()
                .map(|v| v.as_ref().map(|(s, _)| *s))
                .collect();
            for (node, v) in chunk.iter().zip(visited) {
                if let Some((_, Some(eval))) = v {
                    composition.propose(
                        Candidate {
                            place: node.place,
                            eval,
                        },
                        &ctx,
                    );
                    if composition.should_stop() {
                        reason = StopReason::PrecisionReached;
                        break 'levels;
                    }
                }
            }
            if interrupted {
                ctl.check()?;
                reason = StopReason::TimeLimit;
                break 'levels;
            }
            let pairs: Vec<(&Node<W>, NodeStatus)> = chunk
                .iter()
                .zip(statuses.into_iter().map(|s| s.unwrap()))
                .collect();
            let children = map_ordered(&pairs, settings.parallel, |(n, s)| tree.children(n, *s));
            next.extend(children.into_iter().flatten());
        }
        ctl.progress("Traversing candidate tree levels", level as u64 - 1, None);
        frontier = next;
        level += 1;
        // Revisit deferred places whenever a new level is reached
        composition.revisit(&ComposeContext { depth: level });
        if composition.should_stop() {
            reason = StopReason::PrecisionReached;
            break;
        }
    }
    if reason == StopReason::Exhausted {
        for k in 1..=settings.extra_depth {
            ctl.check()?;
            composition.revisit(&ComposeContext { depth: level + k });
            if composition.should_stop() {
                reason = StopReason::PrecisionReached;
                break;
            }
        }
    }
    Ok(reason)
}

/// Depth-first traversal of the subtree rooted in `node`, appending its fitting places to `out`
/// in pre-order
#[allow(clippy::too_many_arguments)]
fn dfs_subtree<const W: usize, L: EstLog<W> + ?Sized>(
    log: &L,
    tree: &CandidateTree,
    node: &Node<W>,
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
    let (status, eval) = visit(log, node, settings.tau, counters);
    if let Some(eval) = eval {
        out.push(Candidate {
            place: node.place,
            eval,
        });
    }
    let children = tree.children(node, status);
    if settings.parallel && node.place.depth() <= PAR_SPLIT_DEPTH && children.len() > 1 {
        // Subtrees in parallel, each into its own buffer, concatenated in child order
        let parts: Vec<Vec<Candidate<W>>> = children
            .par_iter()
            .map(|c| {
                let mut part = Vec::new();
                dfs_subtree(log, tree, c, settings, counters, stop, ctl, &mut part);
                part
            })
            .collect();
        for part in parts {
            out.extend(part);
        }
    } else {
        for c in &children {
            dfs_subtree(log, tree, c, settings, counters, stop, ctl, out);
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
    composition: &mut Composition<'_, W>,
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
            dfs_subtree(log, tree, r, settings, counters, &stop, ctl, &mut out);
            out
        });
        ctl.check()?;
        for cand in results.into_iter().flatten() {
            let ctx = ComposeContext {
                depth: cand.place.depth(),
            };
            composition.propose(cand, &ctx);
            if composition.should_stop() {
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
