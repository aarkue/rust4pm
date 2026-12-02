//! ETC-precision guided composition (Groß, Mannel & van der Aalst, 2023, Sec. IV)
//!
//! The log is replayed on its prefix automaton: one state per proper prefix `s` of a trace,
//! weighted by the number of traces passing through it, with the activities that follow it in
//! the log (*reflected*, `R(s)`). An activity is *allowed* in `s` if each of its input places
//! holds a token after `s`, and *escaping* if it is allowed but not reflected. The model's
//! precision is `1 − Σ escaping / Σ allowed` (Def. 7–9).
//!
//! Adding a place `(I|O)` can only change whether activities of `O` are allowed, so the counts
//! are updated incrementally (Def. 10). A place is added only if it removes some escaping
//! occurrence (Def. 11); places whose removal would no longer change any count are then revoked
//! as implicit (Def. 12). The search stops once the precision reaches `ρ`.
//!
//! Token counts after a prefix are not clamped, so for `τ < 1`, missing tokens in a place count
//! negatively, as proposed in the paper.

use std::collections::HashMap;

use super::{
    super::{
        act_set::{Act, ActSet, VariantSet},
        log::EstLog,
        place::Place,
    },
    Candidate, ComposeContext, Composer, Decision, PlaceId, PlaceSet,
};

/// A set of prefix automaton states
type StateSet = VariantSet;

/// Prefix automaton of a log, restricted to proper prefixes
#[derive(Debug, Clone)]
pub(crate) struct PrefixAutomaton<const W: usize> {
    /// Parent state (`usize::MAX` for the root)
    parent: Vec<usize>,
    /// Activity leading from the parent to the state
    via: Vec<Act>,
    /// Number of traces passing through the state (and continuing)
    weight: Vec<u64>,
    /// Activities following the state in the log
    reflected: Vec<ActSet<W>>,
}

impl<const W: usize> PrefixAutomaton<W> {
    /// The prefix automaton of `sequences` with `weights`
    pub(crate) fn new(sequences: &[&[Act]], weights: &[u64]) -> Self {
        let mut pa = PrefixAutomaton {
            parent: vec![usize::MAX],
            via: vec![0],
            weight: vec![0],
            reflected: vec![ActSet::EMPTY],
        };
        let mut children: HashMap<(usize, Act), usize> = HashMap::new();
        for (seq, &w) in sequences.iter().zip(weights) {
            let mut s = 0;
            for (j, &a) in seq.iter().enumerate() {
                pa.weight[s] += w;
                pa.reflected[s] = pa.reflected[s].with(a);
                if j + 1 == seq.len() {
                    break;
                }
                s = *children.entry((s, a)).or_insert_with(|| {
                    pa.parent.push(s);
                    pa.via.push(a);
                    pa.weight.push(0);
                    pa.reflected.push(ActSet::EMPTY);
                    pa.parent.len() - 1
                });
            }
        }
        pa
    }

    /// Number of states
    pub(crate) fn len(&self) -> usize {
        self.parent.len()
    }

    /// States in which `place` holds no token (its token count is below one)
    ///
    /// Parents are created before their children, so one pass in index order suffices. `tokens`
    /// is scratch space; `out` is overwritten.
    pub(crate) fn deficient_states_into(
        &self,
        place: &Place<W>,
        tokens: &mut Vec<i32>,
        out: &mut StateSet,
    ) {
        tokens.clear();
        tokens.resize(self.len(), 0);
        out.reset(self.len());
        out.insert(0);
        for s in 1..self.len() {
            let a = self.via[s];
            let mut t = tokens[self.parent[s]];
            if place.output.contains(a) {
                t -= 1;
            }
            if place.input.contains(a) {
                t += 1;
            }
            tokens[s] = t;
            if t < 1 {
                out.insert(s);
            }
        }
    }

    /// States in which `place` holds no token
    pub(crate) fn deficient_states(&self, place: &Place<W>) -> StateSet {
        let mut out = StateSet::new(self.len());
        self.deficient_states_into(place, &mut Vec::new(), &mut out);
        out
    }
}

/// The ETC-based composer
#[derive(Debug)]
pub(crate) struct EtcComposer<const W: usize> {
    pa: PrefixAutomaton<W>,
    start: Act,
    n_acts: usize,
    /// `blocked[a * |S| + s]`: number of selected input places of `a` without a token in `s`
    blocked: Vec<u16>,
    allowed: Vec<u64>,
    escaping: Vec<u64>,
    sum_allowed: u64,
    sum_escaping: u64,
    rho: f64,
    /// Deficient states of the selected places
    deficient: HashMap<Place<W>, StateSet>,
    /// Deficient states of the last deliberated place
    last: Option<(Place<W>, StateSet)>,
    /// Scratch space for token counts per state
    tokens: Vec<i32>,
    /// Scratch space for the deficient states of a proposed place
    scratch: StateSet,
    /// Places this composer revoked and already accounted for
    pending_revoked: Vec<Place<W>>,
}

impl<const W: usize> EtcComposer<W> {
    /// A composer for the sequential `log` stopping at precision `rho`
    ///
    /// Panics if the log is not sequential.
    pub(crate) fn new(log: &dyn EstLog<W>, rho: f64) -> Self {
        assert!(
            log.is_sequential(),
            "ETC-based composition requires a sequential log"
        );
        let sequences: Vec<&[Act]> = (0..log.num_variants())
            .map(|v| log.sequence(v).unwrap())
            .collect();
        let pa = PrefixAutomaton::new(&sequences, log.weights());
        let n_acts = log.num_activities();
        let start = log.start();
        let mut allowed = vec![0u64; n_acts];
        let mut escaping = vec![0u64; n_acts];
        // Initial activity mappings (Def. 8): the start activity is only allowed (and
        // reflected) in the initial state, every other activity in every state.
        for s in 0..pa.len() {
            let w = pa.weight[s];
            for a in 0..n_acts as Act {
                if a == start {
                    continue;
                }
                allowed[a as usize] += w;
                if !pa.reflected[s].contains(a) {
                    escaping[a as usize] += w;
                }
            }
        }
        allowed[start as usize] = pa.weight[0];
        let sum_allowed = allowed.iter().sum();
        let sum_escaping = escaping.iter().sum();
        EtcComposer {
            blocked: vec![0; n_acts * pa.len()],
            pa,
            start,
            n_acts,
            allowed,
            escaping,
            sum_allowed,
            sum_escaping,
            rho,
            deficient: HashMap::new(),
            last: None,
            pending_revoked: Vec::new(),
            tokens: Vec::new(),
            scratch: StateSet::new(0),
        }
    }

    /// Current (approximated) ETC precision
    pub(crate) fn current_precision(&self) -> f64 {
        if self.sum_allowed == 0 {
            1.0
        } else {
            1.0 - self.sum_escaping as f64 / self.sum_allowed as f64
        }
    }

    fn idx(&self, a: Act, s: usize) -> usize {
        a as usize * self.pa.len() + s
    }

    fn deficient_of(&mut self, place: &Place<W>) -> StateSet {
        match self.last.take() {
            Some((p, d)) if p == *place => d,
            _ => self.pa.deficient_states(place),
        }
    }

    fn add_counts(&mut self, place: &Place<W>, d: &StateSet) {
        for o in place.output.iter() {
            debug_assert!(o != self.start);
            for s in d.iter() {
                let i = self.idx(o, s);
                if self.blocked[i] == 0 {
                    let w = self.pa.weight[s];
                    self.allowed[o as usize] -= w;
                    self.sum_allowed -= w;
                    if !self.pa.reflected[s].contains(o) {
                        self.escaping[o as usize] -= w;
                        self.sum_escaping -= w;
                    }
                }
                self.blocked[i] += 1;
            }
        }
    }

    fn remove_counts(&mut self, place: &Place<W>, d: &StateSet) {
        for o in place.output.iter() {
            for s in d.iter() {
                let i = self.idx(o, s);
                self.blocked[i] -= 1;
                if self.blocked[i] == 0 {
                    let w = self.pa.weight[s];
                    self.allowed[o as usize] += w;
                    self.sum_allowed += w;
                    if !self.pa.reflected[s].contains(o) {
                        self.escaping[o as usize] += w;
                        self.sum_escaping += w;
                    }
                }
            }
        }
    }

    /// Whether removing a selected place with output `place.output` and deficient states `d`
    /// would leave all counts unchanged
    fn removal_changes_nothing(&self, place: &Place<W>, d: &StateSet) -> bool {
        place
            .output
            .iter()
            .all(|o| d.iter().all(|s| self.blocked[self.idx(o, s)] >= 2))
    }

    /// Number of activities
    #[allow(unused)]
    pub(crate) fn num_activities(&self) -> usize {
        self.n_acts
    }
}

impl<const W: usize> Composer<W> for EtcComposer<W> {
    fn deliberate(
        &mut self,
        cand: &Candidate<W>,
        _places: &PlaceSet<W>,
        _ctx: &ComposeContext,
    ) -> Decision {
        self.pa
            .deficient_states_into(&cand.place, &mut self.tokens, &mut self.scratch);
        let d = &self.scratch;
        // Def. 11: add iff some escaping occurrence of an output activity disappears
        let reduces = cand.place.output.iter().any(|o| {
            d.iter()
                .any(|s| self.blocked[self.idx(o, s)] == 0 && !self.pa.reflected[s].contains(o))
        });
        if reduces {
            // Keep the states for `accepted`; the scratch space is replaced
            let d = std::mem::replace(&mut self.scratch, StateSet::new(0));
            self.last = Some((cand.place, d));
            Decision::Accept
        } else {
            Decision::Reject
        }
    }

    fn accepted(
        &mut self,
        id: PlaceId,
        places: &PlaceSet<W>,
        _ctx: &ComposeContext,
    ) -> Vec<PlaceId> {
        let place = places.get(id).unwrap().place;
        let d = self.deficient_of(&place);
        self.add_counts(&place, &d);
        self.deficient.insert(place, d);
        // Def. 12: revoke selected places sharing an output activity whose removal no longer
        // changes the counts, one after the other
        let mut revoke = Vec::new();
        for (qid, q) in places.iter() {
            if qid == id || !q.place.output.intersects(place.output) {
                continue;
            }
            let dq = &self.deficient[&q.place];
            if self.removal_changes_nothing(&q.place, dq) {
                let dq = self.deficient.remove(&q.place).unwrap();
                self.remove_counts(&q.place, &dq);
                self.pending_revoked.push(q.place);
                revoke.push(qid);
            }
        }
        revoke
    }

    fn removed(&mut self, cand: &Candidate<W>, _places: &PlaceSet<W>) {
        if let Some(i) = self.pending_revoked.iter().position(|p| *p == cand.place) {
            self.pending_revoked.swap_remove(i);
            return;
        }
        // Removed by another composer
        if let Some(d) = self.deficient.remove(&cand.place) {
            self.remove_counts(&cand.place, &d);
        }
    }

    fn should_stop(&self) -> bool {
        self.current_precision() >= self.rho - 1e-12
    }

    fn precision(&self) -> Option<f64> {
        Some(self.current_precision())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::discovery::case_centric::est_miner::{
        composition::{Candidate, ComposeContext, Composition},
        evaluation::{evaluate_place, fitness::seq_log},
        log::SequenceLog,
    };

    fn place(log: &SequenceLog<2>, i: &[&str], o: &[&str]) -> Place<2> {
        let idx = |n: &&str| {
            let n = match *n {
                "▶" => "__START",
                "■" => "__END",
                x => x,
            };
            log.activities().iter().position(|a| a == n).unwrap() as Act
        };
        Place::new(i.iter().map(idx).collect(), o.iter().map(idx).collect())
    }

    #[test]
    fn precision_paper_example() {
        // L = [<▶,a,c,d,■>^13, <▶,b,c,e,■>^42], τ = ρ = 1
        let log = seq_log(&["a", "b", "c", "d", "e"], &[("a c d", 13), ("b c e", 42)]);
        let etc = EtcComposer::new(&log, 1.0);
        assert!((etc.current_precision() - (1.0 - 1375.0 / 1705.0)).abs() < 1e-12);
        assert!((etc.current_precision() - 0.194).abs() < 1e-3);

        let mut comp = Composition::new(vec![Box::new(etc)]);
        let ctx = ComposeContext { depth: 2 };
        let propose = |comp: &mut Composition<'_, 2>, i: &[&str], o: &[&str]| {
            let p = place(&log, i, o);
            let eval = evaluate_place(&log, &p, 1.0);
            assert!(eval.fitting, "{}", p.display(log.activities()));
            comp.propose(Candidate { place: p, eval }, &ctx)
        };
        for (i, o) in [
            (&["▶"][..], &["c"][..]),
            (&["a"], &["d"]),
            (&["b"], &["e"]),
            (&["c"], &["■"]),
        ] {
            assert_eq!(propose(&mut comp, i, o), Decision::Accept);
        }
        assert_eq!(comp.places().len(), 4);
        // p5 = (▶|■) restricts no escaping activity
        assert_eq!(propose(&mut comp, &["▶"], &["■"]), Decision::Reject);
        assert_eq!(propose(&mut comp, &["▶"], &["a", "b"]), Decision::Accept);
        // p7 = (a,b|c) makes (▶|c) implicit
        assert_eq!(propose(&mut comp, &["a", "b"], &["c"]), Decision::Accept);
        assert!(!comp.places().contains(&place(&log, &["▶"], &["c"])));
        // p8 = (c|d,e) keeps the long-term dependencies
        assert_eq!(propose(&mut comp, &["c"], &["d", "e"]), Decision::Accept);
        assert!(comp.places().contains(&place(&log, &["a"], &["d"])));
        assert!(comp.places().contains(&place(&log, &["b"], &["e"])));
        assert!(!comp.should_stop());
        // p9 = (d,e|■) makes (c|■) implicit and reaches precision 1
        assert_eq!(propose(&mut comp, &["d", "e"], &["■"]), Decision::Accept);
        assert!(!comp.places().contains(&place(&log, &["c"], &["■"])));
        assert_eq!(comp.places().len(), 6);
        assert!((comp.precision().unwrap() - 1.0).abs() < 1e-12);
        assert!(comp.should_stop());
    }
}
