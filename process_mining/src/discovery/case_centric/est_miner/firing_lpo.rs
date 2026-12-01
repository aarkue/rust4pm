//! Replaying a labeled partial order on a single place (eST² Miner, Folz-Weinstein et al.)
//!
//! A place `(I|O)` is valid for an LPO if there is a compact token flow (Def. 4): every node
//! labeled with an activity of `O` receives a token from a node before it (labeled with an
//! activity of `I`), and every node passes on what it received minus what it consumed plus what
//! it produced. For unweighted, initially empty places, flows decompose into token paths from
//! producers to consumers, so the place is **not underfed** iff every consuming node can be
//! assigned its own producing node strictly before it, i.e., iff a bipartite matching saturates
//! the consumers. A node that both consumes and produces (self-loop) cannot feed itself. The
//! final marking is unique, so the place is **overfed** iff there are more producers than
//! consumers.
//!
//! Following the Firing LPO algorithm, cheap heuristics decide most cases before the exact
//! matching runs:
//! - a totally ordered LPO is replayed with the token game,
//! - more consumers than producers means underfed,
//! - a forward and a backward greedy assignment: if one succeeds, the place is not underfed; if
//!   one fails without ever having had a choice, it is underfed,
//! - otherwise, augmenting paths decide.

use super::{
    act_set::Act,
    log::{sequential::replay_sequence, VariantReplay},
    place::Place,
};

/// A labeled partial order with unique start and end nodes, prepared for replay
///
/// Nodes are numbered topologically; node `0` is the start node, the last node the end node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LpoVariant {
    /// Activity of each node
    pub(crate) labels: Vec<Act>,
    /// Strict predecessors of each node, as bit sets
    pub(crate) below: Vec<Vec<u64>>,
    /// Whether the order is total
    pub(crate) chain: bool,
}

impl LpoVariant {
    /// Whether node `u` is strictly before node `v`
    #[inline]
    pub(crate) fn is_below(&self, u: usize, v: usize) -> bool {
        self.below[v][u / 64] & (1 << (u % 64)) != 0
    }
}

/// Result of a heuristic
enum Outcome {
    Underfed(bool),
    Undecided,
}

/// Greedy assignment of consumers (in the given order) to unused producers before them,
/// choosing by `pick` among the candidates
fn greedy(
    lpo: &LpoVariant,
    producers: &[usize],
    consumers: impl Iterator<Item = usize>,
    pick_latest: bool,
) -> Outcome {
    let mut used = vec![false; producers.len()];
    let mut had_choice = false;
    for w in consumers {
        let mut candidates = producers
            .iter()
            .enumerate()
            .filter(|(i, &p)| !used[*i] && lpo.is_below(p, w))
            .map(|(i, _)| i);
        let chosen = if pick_latest {
            candidates.next_back()
        } else {
            candidates.next()
        };
        match chosen {
            None => {
                return if had_choice {
                    Outcome::Undecided
                } else {
                    Outcome::Underfed(true)
                }
            }
            Some(i) => {
                let count = producers
                    .iter()
                    .enumerate()
                    .filter(|(j, &p)| !used[*j] && lpo.is_below(p, w))
                    .count();
                had_choice |= count > 1;
                used[i] = true;
            }
        }
    }
    Outcome::Underfed(false)
}

/// Exact decision: whether every consumer can be matched to its own earlier producer
pub(crate) fn consumers_can_be_matched(
    lpo: &LpoVariant,
    producers: &[usize],
    consumers: &[usize],
) -> bool {
    // Kuhn's augmenting paths
    let mut match_of_producer: Vec<Option<usize>> = vec![None; producers.len()];
    fn augment(
        lpo: &LpoVariant,
        producers: &[usize],
        consumers: &[usize],
        c: usize,
        seen: &mut [bool],
        match_of_producer: &mut [Option<usize>],
    ) -> bool {
        for (i, &p) in producers.iter().enumerate() {
            if seen[i] || !lpo.is_below(p, consumers[c]) {
                continue;
            }
            seen[i] = true;
            let free = match match_of_producer[i] {
                None => true,
                Some(other) => augment(lpo, producers, consumers, other, seen, match_of_producer),
            };
            if free {
                match_of_producer[i] = Some(c);
                return true;
            }
        }
        false
    }
    for c in 0..consumers.len() {
        let mut seen = vec![false; producers.len()];
        if !augment(
            lpo,
            producers,
            consumers,
            c,
            &mut seen,
            &mut match_of_producer,
        ) {
            return false;
        }
    }
    true
}

/// Replay `lpo` on `place`
pub(crate) fn fire_place(lpo: &LpoVariant, place: &Place) -> VariantReplay {
    if lpo.chain {
        return replay_sequence(&lpo.labels, place);
    }
    let producers: Vec<usize> = (0..lpo.labels.len())
        .filter(|&v| place.input.contains(lpo.labels[v]))
        .collect();
    let consumers: Vec<usize> = (0..lpo.labels.len())
        .filter(|&v| place.output.contains(lpo.labels[v]))
        .collect();
    let overfed = producers.len() > consumers.len();
    if consumers.len() > producers.len() {
        return VariantReplay {
            underfed: true,
            overfed,
        };
    }
    let underfed = match greedy(lpo, &producers, consumers.iter().copied(), true) {
        Outcome::Underfed(u) => u,
        Outcome::Undecided => {
            match greedy(lpo, &producers, consumers.iter().rev().copied(), false) {
                Outcome::Underfed(u) => u,
                Outcome::Undecided => !consumers_can_be_matched(lpo, &producers, &consumers),
            }
        }
    };
    VariantReplay { underfed, overfed }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::event_data::case_centric::utils::partial_orders::Lpo;
    use crate::discovery::case_centric::est_miner::{
        act_set::ActSet, log::partial_order::variant_from_lpo,
    };

    struct Rng(u64);
    impl Rng {
        fn below(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0 % n
        }
    }

    /// Exhaustive check of a matching saturating the consumers
    fn brute_force(lpo: &LpoVariant, producers: &[usize], consumers: &[usize]) -> bool {
        fn go(lpo: &LpoVariant, p: &[usize], c: &[usize], used: &mut Vec<bool>, k: usize) -> bool {
            if k == c.len() {
                return true;
            }
            for i in 0..p.len() {
                if !used[i] && lpo.is_below(p[i], c[k]) {
                    used[i] = true;
                    if go(lpo, p, c, used, k + 1) {
                        return true;
                    }
                    used[i] = false;
                }
            }
            false
        }
        go(
            lpo,
            producers,
            consumers,
            &mut vec![false; producers.len()],
            0,
        )
    }

    fn random_lpo(rng: &mut Rng, n_labels: u64) -> LpoVariant {
        let n = 1 + rng.below(7) as usize;
        let labels: Vec<usize> = (0..n).map(|_| rng.below(n_labels) as usize).collect();
        let mut rel = Vec::new();
        for u in 0..n {
            for v in u + 1..n {
                if rng.below(3) == 0 {
                    rel.push((u, v));
                }
            }
        }
        // start = n_labels, end = n_labels + 1
        variant_from_lpo(
            &Lpo::new(labels, &rel).unwrap(),
            |l| l as Act,
            n_labels as Act,
            n_labels as Act + 1,
        )
    }

    #[test]
    fn heuristics_agree_with_exhaustive_search() {
        let mut rng = Rng(0xDEAD_BEEF);
        for _ in 0..3000 {
            let lpo = random_lpo(&mut rng, 3);
            let set = |rng: &mut Rng| -> ActSet {
                (0..1 + rng.below(3)).map(|_| rng.below(5) as Act).collect()
            };
            let place = Place::new(set(&mut rng).without(4), set(&mut rng).without(3));
            if !place.is_valid() {
                continue;
            }
            let r = fire_place(&lpo, &place);
            let producers: Vec<usize> = (0..lpo.labels.len())
                .filter(|&v| place.input.contains(lpo.labels[v]))
                .collect();
            let consumers: Vec<usize> = (0..lpo.labels.len())
                .filter(|&v| place.output.contains(lpo.labels[v]))
                .collect();
            assert_eq!(r.underfed, !brute_force(&lpo, &producers, &consumers));
            assert_eq!(r.overfed, producers.len() > consumers.len());
            // The exact stage alone agrees as well
            assert_eq!(
                consumers_can_be_matched(&lpo, &producers, &consumers),
                brute_force(&lpo, &producers, &consumers)
            );
            // Valid for the LPO implies valid for every linearization; check the topological one
            if !r.underfed && !r.overfed {
                assert!(replay_sequence(&lpo.labels, &place).fitting());
            }
        }
    }

    #[test]
    fn concurrent_consumers_need_their_own_tokens() {
        // ▶ -> a, then b and c concurrently: (a|b,c) is underfed, (▶,a|b,c) is not
        let lpo = variant_from_lpo(
            &Lpo::new(vec![0, 1, 2], &[(0, 1), (0, 2)]).unwrap(),
            |l| l as Act,
            3,
            4,
        );
        let p = |i: &[Act], o: &[Act]| {
            Place::new(i.iter().copied().collect(), o.iter().copied().collect())
        };
        assert!(fire_place(&lpo, &p(&[0], &[1, 2])).underfed);
        let r = fire_place(&lpo, &p(&[3, 0], &[1, 2]));
        assert!(r.fitting());
        // A token produced by a concurrent node cannot be used: (b|c) is underfed and overfed
        let r = fire_place(&lpo, &p(&[1], &[2]));
        assert!(r.underfed && !r.overfed);
    }

    #[test]
    fn est2_paper_fig_3_place_p4_is_valid() {
        // Register < Analyze Defect < {Inform User, Repair (Complex)};
        // Repair (Complex) < Test Repair < Restart Repair < Repair (Simple) < Test Repair' <
        // Archive Repair; Inform User < Archive Repair
        // Activities: 0 Register, 1 Analyze, 2 Inform, 3 RepairC, 4 Test, 5 Restart, 6 RepairS,
        // 7 Archive
        let labels = vec![0, 1, 2, 3, 4, 5, 6, 4, 7];
        let rel = [
            (0, 1),
            (1, 2),
            (1, 3),
            (3, 4),
            (4, 5),
            (5, 6),
            (6, 7),
            (7, 8),
            (2, 8),
        ];
        let lpo = variant_from_lpo(&Lpo::new(labels, &rel).unwrap(), |l| l as Act, 8, 9);
        // p4 = (Analyze Defect, Restart Repair | Repair (Complex), Repair (Simple))
        let p4 = Place::new([1, 5].into_iter().collect(), [3, 6].into_iter().collect());
        assert!(fire_place(&lpo, &p4).fitting());
    }
}
