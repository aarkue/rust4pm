//! λ-interesting places (Mannel, Epstein & van der Aalst, "Improving the State-Space Traversal
//! of the eST-Miner by Exploiting Underlying Log Structures", Sec. 5)
//!
//! For activities `a, b`, the interest score `⇝((a, b))` is the fraction of the traces containing
//! both in which `b` eventually follows `a` (Def. 8, 9). A place `(I|O)` has the minimum score of
//! its pairs `I × O` and is *λ-interesting* if that is at least `λ`. Children in the candidate
//! tree only add pairs, so their score cannot be higher than their parent's (Prop. 1): a subtree
//! below an uninteresting place can be skipped as a whole.

use std::sync::atomic::{AtomicU64, Ordering};

use super::super::{act_set::Act, log::EstLog, place::Place};

/// Interest scores of all activity pairs and the threshold `λ`
#[derive(Debug)]
pub(crate) struct Interest {
    n: usize,
    /// `scores[a · n + b] = ⇝((a, b))`
    scores: Vec<f64>,
    lambda: f64,
    /// Number of subtrees skipped because their root was not interesting
    pruned: AtomicU64,
}

impl Interest {
    /// Interest scores of `log` with threshold `lambda`
    pub(crate) fn new<const W: usize, L: EstLog<W> + ?Sized>(log: &L, lambda: f64) -> Self {
        let n = log.num_activities();
        let mut follows = vec![0u64; n * n];
        let mut together = vec![0u64; n * n];
        for (v, (&w, &contains)) in log.weights().iter().zip(log.contains()).enumerate() {
            for (b, before) in log.eventually_follows(v) {
                for a in before.iter() {
                    follows[a as usize * n + b as usize] += w;
                }
            }
            for a in contains.iter() {
                for b in contains.iter() {
                    together[a as usize * n + b as usize] += w;
                }
            }
        }
        let scores = follows
            .iter()
            .zip(&together)
            .map(|(&f, &t)| f as f64 / t.max(1) as f64)
            .collect();
        Interest {
            n,
            scores,
            lambda,
            pruned: AtomicU64::new(0),
        }
    }

    /// `⇝((a, b))`
    #[inline]
    pub(crate) fn score(&self, a: Act, b: Act) -> f64 {
        self.scores[a as usize * self.n + b as usize]
    }

    /// Whether the pair `(a, b)` is λ-interesting
    #[inline]
    fn pair_ok(&self, a: Act, b: Act) -> bool {
        self.score(a, b) >= self.lambda - 1e-12
    }

    /// Whether `place` with `a` added to its postset stays λ-interesting, given that `place` is
    pub(crate) fn postset_child_ok<const W: usize>(&self, place: &Place<W>, a: Act) -> bool {
        self.count(place.input.iter().all(|i| self.pair_ok(i, a)))
    }

    /// Whether `place` with `a` added to its preset stays λ-interesting, given that `place` is
    pub(crate) fn preset_child_ok<const W: usize>(&self, place: &Place<W>, a: Act) -> bool {
        self.count(place.output.iter().all(|o| self.pair_ok(a, o)))
    }

    /// Whether the base root `({i}|{o})` is λ-interesting
    pub(crate) fn root_ok(&self, i: Act, o: Act) -> bool {
        self.count(self.pair_ok(i, o))
    }

    fn count(&self, ok: bool) -> bool {
        if !ok {
            self.pruned.fetch_add(1, Ordering::Relaxed);
        }
        ok
    }

    /// Number of subtrees skipped so far
    pub(crate) fn pruned(&self) -> u64 {
        self.pruned.load(Ordering::Relaxed)
    }

    /// The interest score of a whole place (minimum over its pairs)
    #[cfg(test)]
    pub(crate) fn place_score<const W: usize>(&self, place: &Place<W>) -> f64 {
        place
            .input
            .iter()
            .flat_map(|a| place.output.iter().map(move |b| (a, b)))
            .map(|(a, b)| self.score(a, b))
            .fold(1.0, f64::min)
    }

    /// The threshold `λ`
    #[cfg(test)]
    pub(crate) fn lambda(&self) -> f64 {
        self.lambda
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::discovery::case_centric::est_miner::evaluation::fitness::seq_log;

    #[test]
    fn order_paper_example_scores() {
        // L = [<▶,a,c,d,e,■>, <▶,b,c,d,f,■>]: (a|b,e,f)... (a, f) never co-occur, (a, e) always
        // follows, (e, a) never
        let log = seq_log(
            &["a", "b", "c", "d", "e", "f"],
            &[("a c d e", 1), ("b c d f", 1)],
        );
        let id = |n: &str| log.activities().iter().position(|a| a == n).unwrap() as Act;
        let i = Interest::new(&log, 1.0);
        assert_eq!(i.score(id("a"), id("e")), 1.0);
        assert_eq!(i.score(id("e"), id("a")), 0.0);
        // Never together: 0 of max(1, 0)
        assert_eq!(i.score(id("a"), id("f")), 0.0);
        assert_eq!(i.score(id("c"), id("d")), 1.0);
        // c occurs in both traces before the end
        assert_eq!(i.score(id("c"), id("__END")), 1.0);
        let p = Place::<2>::new(
            [id("a"), id("b")].into_iter().collect(),
            [id("e"), id("f")].into_iter().collect(),
        );
        // (a|f) and (b|e) have no evidence: the place p1 of the paper is not interesting
        assert_eq!(i.place_score(&p), 0.0);
        assert!(i.place_score(&p) < i.lambda());
    }
}
