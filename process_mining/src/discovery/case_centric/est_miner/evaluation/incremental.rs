//! Incremental replay along a path of the candidate tree
//!
//! A child in the candidate tree adds one activity `a` to its parent's place. On every variant,
//! its token game only differs from the parent's at the occurrences of `a`. So instead of merging
//! the occurrences of all its activities, a child is replayed on the parent's events in that
//! variant (where the parent consumes or produces), merged with the occurrences of `a`.
//!
//! The parent's events per variant form its [`Trajectory`]. Children usually stop replaying after
//! a few (frequent) variants, so trajectories are built lazily, in blocks of variants, when a
//! child first needs them. A child's trajectory is built from its parent's, so in depth-first
//! traversal, the trajectories along the current path are kept.

use std::sync::OnceLock;

use super::super::{
    act_set::Act,
    log::{EstLog, VariantReplay},
    place::Place,
};

/// Flag of an event that consumes a token from the place
const CONSUME: u32 = 0b10;
/// Flag of an event that produces a token in the place
const PRODUCE: u32 = 0b01;
/// Variants per block of a trajectory
const BLOCK: usize = 64;

/// The flags of activity `a` for `place`
#[inline]
fn flags<const W: usize>(place: &Place<W>, a: Act) -> u32 {
    (u32::from(place.output.contains(a)) << 1) | u32::from(place.input.contains(a))
}

/// The activity `child` adds to `parent`, and its flags for `child`
#[inline]
fn added<const W: usize>(parent: &Place<W>, child: &Place<W>) -> (Act, u32) {
    let a = child
        .input
        .difference(parent.input)
        .iter()
        .chain(child.output.difference(parent.output).iter())
        .next()
        .expect("a child adds one activity to its parent");
    (a, flags(child, a))
}

/// The events of a block of variants
#[derive(Debug)]
struct Block {
    /// The events of the `i`-th variant of the block are `events[starts[i]..starts[i + 1]]`
    starts: [u32; BLOCK + 1],
    /// `position << 2 | flags`, ascending by position within each variant
    events: Vec<u32>,
}

/// Where the events of a trajectory come from
#[derive(Debug)]
enum Source<'p, const W: usize> {
    /// The occurrence lists of the log
    Log,
    /// The parent's trajectory, merged with the occurrences of the added activity `a`
    Parent {
        parent: &'p Trajectory<'p, W>,
        a: Act,
        flags: u32,
    },
}

/// The events of a place in every variant: where it consumes or produces tokens
#[derive(Debug)]
pub(crate) struct Trajectory<'p, const W: usize> {
    place: Place<W>,
    source: Source<'p, W>,
    blocks: Box<[OnceLock<Box<Block>>]>,
}

impl<'p, const W: usize> Trajectory<'p, W> {
    fn new<L: EstLog<W> + ?Sized>(log: &L, place: Place<W>, source: Source<'p, W>) -> Self {
        let blocks = (0..log.num_variants().div_ceil(BLOCK))
            .map(|_| OnceLock::new())
            .collect();
        Trajectory {
            place,
            source,
            blocks,
        }
    }

    /// The trajectory of `place`, from the occurrence lists of the log
    ///
    /// `None` if the log has no occurrence lists (its variants are not sequences).
    pub(crate) fn of_place<L: EstLog<W> + ?Sized>(log: &L, place: &Place<W>) -> Option<Self> {
        if !log.is_sequential() {
            return None;
        }
        Some(Self::new(log, *place, Source::Log))
    }

    /// The trajectory of `child`, which adds one activity to the place of `self`
    pub(crate) fn child<L: EstLog<W> + ?Sized>(
        &'p self,
        log: &L,
        child: &Place<W>,
    ) -> Trajectory<'p, W> {
        let (a, flags) = added(&self.place, child);
        Self::new(
            log,
            *child,
            Source::Parent {
                parent: self,
                a,
                flags,
            },
        )
    }

    /// The events of variant `v`
    #[inline]
    fn events<L: EstLog<W> + ?Sized>(&self, log: &L, v: usize) -> &[u32] {
        let block = self.blocks[v / BLOCK].get_or_init(|| self.build(log, v / BLOCK));
        let i = v % BLOCK;
        &block.events[block.starts[i] as usize..block.starts[i + 1] as usize]
    }

    /// Compute block `b`
    fn build<L: EstLog<W> + ?Sized>(&self, log: &L, b: usize) -> Box<Block> {
        let first = b * BLOCK;
        let last = (first + BLOCK).min(log.num_variants());
        let contains = log.contains();
        let mut block = Box::new(Block {
            starts: [0; BLOCK + 1],
            events: Vec::new(),
        });
        let acts = self.place.activities();
        let mut lists: Vec<(&[u32], u32)> = Vec::new();
        for (v, c) in contains.iter().enumerate().take(last).skip(first) {
            match &self.source {
                Source::Log => {
                    lists.clear();
                    for a in c.intersection(acts).iter() {
                        lists.push((log.occurrences(v, a).unwrap_or(&[]), flags(&self.place, a)));
                    }
                    // Every position holds one activity, so the lists never share a position
                    while let Some((i, p)) = lists
                        .iter()
                        .enumerate()
                        .filter_map(|(i, (l, _))| l.first().map(|&p| (i, p)))
                        .min_by_key(|&(_, p)| p)
                    {
                        let (l, f) = &mut lists[i];
                        block.events.push((p << 2) | *f);
                        *l = &l[1..];
                    }
                }
                Source::Parent { parent, a, flags } => {
                    let own = parent.events(log, v);
                    let occ: &[u32] = if c.contains(*a) {
                        log.occurrences(v, *a).unwrap_or(&[])
                    } else {
                        &[]
                    };
                    merge(own, occ, *flags, |e| block.events.push(e));
                }
            }
            block.starts[v - first + 1] = block.events.len() as u32;
        }
        block
    }

    /// Replays variants on `child`, which adds one activity to the place of `self`
    pub(crate) fn replayer<'a, L: EstLog<W> + ?Sized>(
        &'a self,
        log: &'a L,
        child: &Place<W>,
    ) -> impl FnMut(usize) -> VariantReplay + 'a {
        let (a, fa) = added(&self.place, child);
        move |v| {
            let own = self.events(log, v);
            let occ = log.occurrences(v, a).unwrap_or(&[]);
            let mut tokens: i32 = 0;
            let mut underfed = false;
            merge(own, occ, fa, |e| {
                if e & CONSUME != 0 {
                    tokens -= 1;
                    underfed |= tokens < 0;
                }
                if e & PRODUCE != 0 {
                    tokens += 1;
                }
            });
            VariantReplay {
                underfed,
                overfed: tokens > 0,
            }
        }
    }
}

/// Merge the parent's events `own` with the occurrences `occ` of the added activity (flags `fa`)
/// in position order
///
/// If the added activity already was in the parent's place (a self-loop arises), its positions
/// occur in both; the child's flags `fa` include the parent's.
#[inline]
fn merge(own: &[u32], occ: &[u32], fa: u32, mut emit: impl FnMut(u32)) {
    let (mut i, mut j) = (0, 0);
    while i < own.len() && j < occ.len() {
        let p = own[i] >> 2;
        let q = occ[j];
        if p < q {
            emit(own[i]);
            i += 1;
        } else {
            emit((q << 2) | fa);
            j += 1;
            if p == q {
                i += 1;
            }
        }
    }
    for &e in &own[i..] {
        emit(e);
    }
    for &q in &occ[j..] {
        emit((q << 2) | fa);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::discovery::case_centric::est_miner::{
        act_set::ActSet,
        evaluation::fitness::seq_log,
        log::SequenceLog,
        proposal::{
            ordering::avg_foi_ranks,
            tree::{CandidateTree, Node, NodeStatus, TreeLimits},
        },
    };

    /// Check the subtree of `node` with trajectory `traj`: incremental replay agrees with
    /// replaying from scratch, and extended trajectories with trajectories from scratch
    fn check_subtree(
        log: &SequenceLog<2>,
        tree: &CandidateTree,
        node: &Node<2>,
        traj: &Trajectory<'_, 2>,
    ) {
        let n = log.num_variants();
        let scratch = Trajectory::of_place(log, &node.place).unwrap();
        // Query in a scrambled order, so that blocks are built out of order
        for v in (0..n).rev().chain(0..n) {
            assert_eq!(
                traj.events(log, v),
                scratch.events(log, v),
                "{:?}",
                node.place
            );
        }
        for child in tree.children(node, &NodeStatus::default()) {
            let mut replay = traj.replayer(log, &child.place);
            for v in 0..n {
                assert_eq!(replay(v), log.replay(v, &child.place), "{:?}", child.place);
            }
            let t = traj.child(log, &child.place);
            check_subtree(log, tree, &child, &t);
        }
    }

    /// Along every path of the unpruned tree
    fn check_tree(log: &SequenceLog<2>) {
        let tree = CandidateTree::new(
            avg_foi_ranks(log),
            log.start(),
            log.end(),
            TreeLimits::NONE,
            None,
        );
        for r in tree.roots() {
            let t = Trajectory::of_place(log, &r.place).unwrap();
            check_subtree(log, &tree, &r, &t);
        }
    }

    #[test]
    fn incremental_replay_matches_replay() {
        check_tree(&seq_log(
            &["a", "b", "c"],
            &[
                ("a b c", 3),
                ("a c b b", 2),
                ("c a", 1),
                ("b b a c a", 1),
                ("", 1),
            ],
        ));
    }

    #[test]
    fn several_blocks() {
        // More than one block of variants
        let traces: Vec<String> = (0..150)
            .map(|i| {
                let mut t = vec!["a"; i % 4];
                t.extend(vec!["b"; (i / 4) % 3]);
                t.extend(vec!["a"; i % 5]);
                t.extend(vec!["b"; i / 12]);
                t.join(" ")
            })
            .collect();
        let variants: Vec<(&str, u64)> = traces.iter().map(|t| (t.as_str(), 1)).collect();
        let log = seq_log(&["a", "b"], &variants);
        assert!(log.num_variants() > BLOCK);
        check_tree(&log);
    }

    #[test]
    fn self_loops_are_merged() {
        let log = seq_log(&["a", "b"], &[("a b a b", 1), ("b a", 1)]);
        let idx = |n: &str| log.activities().iter().position(|x| x == n).unwrap() as Act;
        let (a, b) = (idx("a"), idx("b"));
        // (a|b) extended by a in the postset: (a|a,b), a self-loop on a
        let parent = Place::new(ActSet::singleton(a), ActSet::singleton(b));
        let child = Place::new(ActSet::singleton(a), [a, b].into_iter().collect());
        let t = Trajectory::of_place(&log, &parent).unwrap();
        let mut replay = t.replayer(&log, &child);
        for v in 0..log.num_variants() {
            assert_eq!(replay(v), log.replay(v, &child));
        }
        let ext = t.child(&log, &child);
        let scratch = Trajectory::of_place(&log, &child).unwrap();
        for v in 0..log.num_variants() {
            assert_eq!(ext.events(&log, v), scratch.events(&log, v));
        }
    }
}
