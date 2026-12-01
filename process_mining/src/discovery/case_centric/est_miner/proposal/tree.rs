//! The complete candidate tree and its subtree-monotone constraints
//!
//! Every candidate place `(I|O)` with `I ⊆ A \ {■}`, `O ⊆ A \ {▶}`, both non-empty, is in
//! exactly one tree, rooted in a base root with `|I| = |O| = 1` (Mannel & van der Aalst, 2019,
//! Def. 6, Lemma 2). A node has
//! - *postset (blue) children* `(I | O ∪ {a})` for every `a` above all of `O` in `>_o`, and,
//! - only if `|O| = 1`, *preset (red) children* `(I ∪ {a} | O)` for every `a` above all of `I`
//!   in `>_i`.
//!
//! Postset children come first, which lets underfed places cut their (larger) postset subtrees
//! early (`SPECpp`, Def. 14).
//!
//! Children are only generated if they satisfy the constraints. All of them are
//! subtree-monotone, i.e., if a node violates them, so does its whole subtree, so constrained
//! traversal still visits every admissible candidate (`SPECpp`, Thm. 1):
//! - the global limits on `|I| + |O|`, `|I|` and `|O|`,
//! - the fitness-based pruning: postset subtrees of underfed places only contain underfed
//!   places, preset subtrees of overfed places only overfed ones (Lemma 3, 4).

use super::super::{
    act_set::{Act, ActSet},
    place::Place,
};
use super::ordering::Ranks;

/// Limits on the candidate places, `usize::MAX` for none
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TreeLimits {
    /// Maximal `|I| + |O|`
    pub(crate) max_depth: usize,
    /// Maximal `|I|`
    pub(crate) max_in: usize,
    /// Maximal `|O|`
    pub(crate) max_out: usize,
}

impl TreeLimits {
    /// No limits
    #[allow(unused)]
    pub(crate) const NONE: TreeLimits = TreeLimits {
        max_depth: usize::MAX,
        max_in: usize::MAX,
        max_out: usize::MAX,
    };

    /// Whether `place` satisfies the limits
    #[cfg(test)]
    pub(crate) fn admits(&self, place: &Place) -> bool {
        place.depth() <= self.max_depth
            && place.input.len() <= self.max_in
            && place.output.len() <= self.max_out
    }
}

/// A node of the candidate tree
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Node {
    /// The candidate place
    pub(crate) place: Place,
    /// Largest `>_i` rank in `I`
    max_in_rank: u8,
    /// Largest `>_o` rank in `O`
    max_out_rank: u8,
    /// Known to be overfed from its parent, so it is not replayed
    pub(crate) known_overfed: bool,
}

/// What is known about a node after visiting it
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct NodeStatus {
    /// Underfed (with respect to the log and `τ`)
    pub(crate) underfed: bool,
    /// Overfed (with respect to the log and `τ`)
    pub(crate) overfed: bool,
}

/// The complete candidate tree of a log, restricted by limits
#[derive(Debug, Clone)]
pub(crate) struct CandidateTree {
    ranks: Ranks,
    start: Act,
    end: Act,
    limits: TreeLimits,
}

impl CandidateTree {
    /// The tree for activity `ranks`, start `start`, end `end` and `limits`
    pub(crate) fn new(ranks: Ranks, start: Act, end: Act, limits: TreeLimits) -> Self {
        CandidateTree {
            ranks,
            start,
            end,
            limits,
        }
    }

    /// The limits of the tree
    #[allow(unused)]
    pub(crate) fn limits(&self) -> &TreeLimits {
        &self.limits
    }

    /// Base roots `({i}|{o})`, ordered by the rank of `i` in `>_i`, then of `o` in `>_o`
    pub(crate) fn roots(&self) -> Vec<Node> {
        let mut roots = Vec::new();
        if self.limits.max_depth < 2 {
            return roots;
        }
        for &i in &self.ranks.by_in_rank {
            if i == self.end {
                continue;
            }
            for &o in &self.ranks.by_out_rank {
                if o == self.start {
                    continue;
                }
                roots.push(Node {
                    place: Place::new(ActSet::singleton(i), ActSet::singleton(o)),
                    max_in_rank: self.ranks.in_rank[i as usize],
                    max_out_rank: self.ranks.out_rank[o as usize],
                    known_overfed: false,
                });
            }
        }
        roots
    }

    /// Activities that can be added to the postset of `node`
    fn postset_extensions(&self, node: &Node) -> impl Iterator<Item = Act> + '_ {
        let from = node.max_out_rank as usize + 1;
        let start = self.start;
        self.ranks.by_out_rank[from.min(self.ranks.by_out_rank.len())..]
            .iter()
            .copied()
            .filter(move |&a| a != start)
    }

    /// Activities that can be added to the preset of `node`
    fn preset_extensions(&self, node: &Node) -> impl Iterator<Item = Act> + '_ {
        let from = node.max_in_rank as usize + 1;
        let end = self.end;
        self.ranks.by_in_rank[from.min(self.ranks.by_in_rank.len())..]
            .iter()
            .copied()
            .filter(move |&a| a != end)
    }

    /// Whether some postset child of a node with output `O` at depth `depth` is admissible
    fn postset_possible(&self, node: &Node, depth: usize) -> bool {
        depth < self.limits.max_depth
            && node.place.output.len() < self.limits.max_out
            && self.postset_extensions(node).next().is_some()
    }

    /// The admissible children of `node`, given its status, postset children first
    pub(crate) fn children(&self, node: &Node, status: NodeStatus) -> Vec<Node> {
        let mut out = Vec::new();
        let depth = node.place.depth();
        let place = node.place;
        // Postset children: (I | O ∪ {a}). All underfed if `node` is underfed.
        if !status.underfed && self.postset_possible(node, depth) {
            for a in self.postset_extensions(node) {
                out.push(Node {
                    place: Place::new(place.input, place.output.with(a)),
                    max_in_rank: node.max_in_rank,
                    max_out_rank: self.ranks.out_rank[a as usize],
                    known_overfed: false,
                });
            }
        }
        // Preset children: (I ∪ {a} | O), only for |O| = 1. All overfed if `node` is overfed.
        if place.output.len() == 1
            && depth < self.limits.max_depth
            && place.input.len() < self.limits.max_in
        {
            // A preset child keeps `O`, so it (and its own preset subtree) only has postset
            // children if `node` could have some one level deeper. If not, the whole preset
            // subtree of an overfed node is overfed and can be skipped.
            if status.overfed && !self.postset_possible(node, depth + 1) {
                return out;
            }
            for a in self.preset_extensions(node) {
                out.push(Node {
                    place: Place::new(place.input.with(a), place.output),
                    max_in_rank: self.ranks.in_rank[a as usize],
                    max_out_rank: node.max_out_rank,
                    known_overfed: status.overfed,
                });
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;
    use crate::discovery::case_centric::est_miner::{
        evaluation::fitness::seq_log, log::EstLog, proposal::ordering::avg_foi_ranks,
    };

    fn all_nodes(tree: &CandidateTree) -> Vec<Place> {
        let mut out = Vec::new();
        let mut stack: Vec<Node> = tree.roots().into_iter().rev().collect();
        while let Some(n) = stack.pop() {
            out.push(n.place);
            let mut ch = tree.children(&n, NodeStatus::default());
            ch.reverse();
            stack.extend(ch);
        }
        out
    }

    fn tree_for(limits: TreeLimits) -> (CandidateTree, usize) {
        let log = seq_log(&["a", "b"], &[("a b", 2), ("b a", 1)]);
        let tree = CandidateTree::new(avg_foi_ranks(&log), log.start(), log.end(), limits);
        (tree, log.num_activities())
    }

    #[test]
    fn every_candidate_exactly_once() {
        // Activities {▶, a, b, ■}: (2^3 - 1)^2 = 49 candidates
        let (tree, _) = tree_for(TreeLimits::NONE);
        let nodes = all_nodes(&tree);
        assert_eq!(nodes.len(), 49);
        let unique: HashSet<Place> = nodes.iter().copied().collect();
        assert_eq!(unique.len(), 49);
        assert!(nodes.iter().all(|p| p.is_valid()));
    }

    #[test]
    fn limits_are_respected_and_complete() {
        for (d, i, o) in [(2, 9, 9), (3, 9, 9), (4, 1, 9), (9, 2, 1), (3, 2, 2)] {
            let limits = TreeLimits {
                max_depth: d,
                max_in: i,
                max_out: o,
            };
            let (tree, _) = tree_for(limits);
            let nodes: HashSet<Place> = all_nodes(&tree).into_iter().collect();
            let (full, _) = tree_for(TreeLimits::NONE);
            let expected: HashSet<Place> = all_nodes(&full)
                .into_iter()
                .filter(|p| limits.admits(p))
                .collect();
            assert_eq!(nodes, expected, "limits {limits:?}");
        }
    }

    #[test]
    fn postset_children_come_first() {
        let (tree, _) = tree_for(TreeLimits::NONE);
        for root in tree.roots() {
            let ch = tree.children(&root, NodeStatus::default());
            let first_preset = ch
                .iter()
                .position(|c| c.place.output == root.place.output)
                .unwrap_or(ch.len());
            assert!(ch[first_preset..]
                .iter()
                .all(|c| c.place.output == root.place.output));
        }
    }
}
