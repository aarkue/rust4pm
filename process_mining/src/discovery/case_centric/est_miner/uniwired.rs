//! Uniwired Petri nets (Mannel & van der Aalst, "Finding Uniwired Petri Nets Using eST-Miner",
//! 2019)
//!
//! A place `(I|O)` *wires* the pairs `I × O`; a net is uniwired if no pair is wired by two
//! places (Def. 5). Every place below a candidate in the tree wires the candidate's pairs, so once
//! a place is selected, all candidates wiring one of its pairs are skipped with their subtrees.
//! This prunes almost the whole candidate space (Sec. 5):
//! - The tree is traversed breadth-first, so the simplest fitting place wires a pair.
//! - The fitting places of a level are composed by decreasing directly-follows score
//!   `S((I|O)) = Σ_{x∈I, y∈O} #(x, y) / (|I|·|O|)`, so that of conflicting places of the same
//!   size, the one with the highest token throughput is chosen.
//! - All self-loops `(a, a)` count as wired from the start, so places with self-loops are not
//!   searched. Afterwards, each selected place is extended by the self-loops it still fits with;
//!   each activity gets at most one self-loop, preferring places with higher scores.
//!
//! Pairs stay wired when a place is revoked later (by ETC-guided composition or concurrent
//! implicit place removal): the candidates skipped because of it cannot be revisited.

use std::cmp::Ordering;

use super::{
    act_set::{Act, ActSet},
    composition::{Candidate, ComposeContext, Composer, Decision, PlaceId, PlaceSet},
    evaluation::evaluate_place,
    log::EstLog,
    place::Place,
    postprocessing::{Model, PostContext, PostProcessor},
};

/// Directly-follows counts of a log, weighted by variant frequency
#[derive(Debug, Clone)]
pub(crate) struct DirectlyFollows {
    n: usize,
    /// `counts[a · n + b]`: how often `b` directly follows `a`
    counts: Vec<u64>,
}

impl DirectlyFollows {
    /// The directly-follows counts of `log`
    pub(crate) fn new<const W: usize, L: EstLog<W> + ?Sized>(log: &L) -> Self {
        let n = log.num_activities();
        let mut counts = vec![0u64; n * n];
        for (v, &w) in log.weights().iter().enumerate() {
            for (a, b) in log.directly_follows(v) {
                counts[a as usize * n + b as usize] += w;
            }
        }
        DirectlyFollows { n, counts }
    }

    /// How often `b` directly follows `a`
    pub(crate) fn count(&self, a: Act, b: Act) -> u64 {
        self.counts[a as usize * self.n + b as usize]
    }

    /// The score `S(place)` as a fraction
    fn score<const W: usize>(&self, place: &Place<W>) -> (u128, u128) {
        let mut num: u128 = 0;
        for x in place.input.iter() {
            for y in place.output.iter() {
                num += u128::from(self.count(x, y));
            }
        }
        let den = (place.input.len() * place.output.len()).max(1) as u128;
        (num, den)
    }

    /// Orders places by decreasing score
    pub(crate) fn higher_first<const W: usize>(&self, p: &Place<W>, q: &Place<W>) -> Ordering {
        let (a, b) = self.score(p);
        let (c, d) = self.score(q);
        (c * b).cmp(&(a * d))
    }
}

/// The wired pairs of activities
#[derive(Debug, Clone)]
pub(crate) struct Wires<const W: usize> {
    /// `outputs[a]`: the activities `b` such that `(a, b)` is wired
    outputs: Vec<ActSet<W>>,
}

impl<const W: usize> Wires<W> {
    /// All self-loops `(a, a)` of `n` activities wired
    pub(crate) fn self_loops(n: usize) -> Self {
        Wires {
            outputs: (0..n as Act).map(ActSet::singleton).collect(),
        }
    }

    /// Whether `place` wires a pair that is already wired
    pub(crate) fn biwires(&self, place: &Place<W>) -> bool {
        place
            .input
            .iter()
            .any(|a| self.outputs[a as usize].intersects(place.output))
    }

    /// Wire the pairs of `place`
    pub(crate) fn add(&mut self, place: &Place<W>) {
        for a in place.input.iter() {
            self.outputs[a as usize] = self.outputs[a as usize].union(place.output);
        }
    }
}

/// Rejects places wiring a pair that a selected place wires
#[derive(Debug)]
pub(crate) struct UniwiredComposer<const W: usize> {
    wires: Wires<W>,
}

impl<const W: usize> UniwiredComposer<W> {
    /// A composer for `n` activities
    pub(crate) fn new(n: usize) -> Self {
        UniwiredComposer {
            wires: Wires::self_loops(n),
        }
    }
}

impl<const W: usize> Composer<W> for UniwiredComposer<W> {
    fn deliberate(
        &mut self,
        cand: &Candidate<W>,
        _places: &PlaceSet<W>,
        _ctx: &ComposeContext,
    ) -> Decision {
        if self.wires.biwires(&cand.place) {
            Decision::Reject
        } else {
            Decision::Accept
        }
    }

    fn accepted(
        &mut self,
        id: PlaceId,
        places: &PlaceSet<W>,
        _ctx: &ComposeContext,
    ) -> Vec<PlaceId> {
        self.wires.add(&places.get(id).unwrap().place);
        Vec::new()
    }

    fn excludes(&self, place: &Place<W>) -> bool {
        // Every place below `place` wires its pairs too
        self.wires.biwires(place)
    }
}

/// Extends the selected places by the self-loops they fit with (Sec. 5, "Self-looping places")
#[derive(Debug, Clone, Copy)]
pub(crate) struct UniwiredSelfLoops {
    /// Noise threshold the extended places have to meet
    pub(crate) tau: f64,
    /// Only add self-loops that keep every trace the place replays replayable (with delta
    /// selection, whose guarantee is on the traces the whole net replays)
    pub(crate) keep_replayable: bool,
}

impl<const W: usize> PostProcessor<W> for UniwiredSelfLoops {
    fn apply(&self, mut model: Model<W>, ctx: &PostContext<'_, W>) -> Model<W> {
        let log = ctx.log;
        let df = DirectlyFollows::new(log);
        let mut order: Vec<usize> = (0..model.places.len()).collect();
        order.sort_by(|&i, &j| df.higher_first(&model.places[i], &model.places[j]));
        let artificial = ActSet::singleton(log.start()).with(log.end());
        let mut used = model.places.iter().fold(ActSet::EMPTY, |u, p| {
            u.union(p.input.intersection(p.output))
        });
        let all: ActSet<W> = (0..log.num_activities() as Act).collect();
        let loopable = all
            .difference(artificial)
            .difference(model.removed_activities);
        // A variant counts as replayable by a place if it fits or does not touch it
        let replays = |v: usize, p: &Place<W>| {
            log.replay(v, p).fitting() || !log.contains()[v].intersects(p.activities())
        };
        for i in order {
            let p = model.places[i];
            let fits = |q: &Place<W>| {
                if self.keep_replayable {
                    (0..log.num_variants()).all(|v| !replays(v, &p) || replays(v, q))
                } else {
                    evaluate_place(log, q, self.tau).fitting
                }
            };
            let mut loops = ActSet::EMPTY;
            for a in loopable.difference(used).difference(p.activities()).iter() {
                let looped = loops.with(a);
                let q = Place::new(p.input.union(looped), p.output.union(looped));
                if fits(&q) {
                    loops = looped;
                }
            }
            if !loops.is_empty() {
                // `p` is implicit next to its extension (same tokens, more restricted
                // consumers), so it is replaced instead of copied
                model.places[i] = Place::new(p.input.union(loops), p.output.union(loops));
                used = used.union(loops);
            }
        }
        let mut places = Vec::with_capacity(model.places.len());
        for p in model.places {
            if !places.contains(&p) {
                places.push(p);
            }
        }
        model.places = places;
        model
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::discovery::case_centric::est_miner::evaluation::fitness::seq_log;

    fn set(names: &[String], n: &[&str]) -> ActSet<2> {
        n.iter()
            .map(|x| names.iter().position(|a| a == x).unwrap() as Act)
            .collect()
    }

    #[test]
    fn wires_and_scores() {
        let log = seq_log(&["a", "b", "c"], &[("a b c", 3), ("a c b", 1)]);
        let names = log.activities().to_vec();
        let p = |i: &[&str], o: &[&str]| Place::new(set(&names, i), set(&names, o));
        let mut wires = Wires::<2>::self_loops(log.num_activities());
        assert!(wires.biwires(&p(&["a", "b"], &["b", "c"])));
        assert!(!wires.biwires(&p(&["a"], &["b", "c"])));
        wires.add(&p(&["a"], &["b"]));
        assert!(wires.biwires(&p(&["a"], &["b", "c"])));
        assert!(!wires.biwires(&p(&["b"], &["a", "c"])));
        let df = DirectlyFollows::new(&log);
        let idx = |x: &str| names.iter().position(|a| a == x).unwrap() as Act;
        assert_eq!(df.count(idx("a"), idx("b")), 3);
        assert_eq!(df.count(idx("a"), idx("c")), 1);
        assert_eq!(df.count(idx("c"), idx("b")), 1);
        assert_eq!(df.count(log.start(), idx("a")), 4);
        // S((a|b)) = 3 > S((a|b,c)) = 2 > S((a|c)) = 1
        let order = [p(&["a"], &["c"]), p(&["a"], &["b", "c"]), p(&["a"], &["b"])];
        let mut sorted = order.to_vec();
        sorted.sort_by(|x, y| df.higher_first(x, y));
        assert_eq!(sorted, vec![order[2], order[1], order[0]]);
    }
}
