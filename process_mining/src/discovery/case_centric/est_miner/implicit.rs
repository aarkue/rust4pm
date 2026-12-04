//! Implicit place identification (Mannel, Bergenthum & van der Aalst, "Removing Implicit Places
//! Using Regions for Process Discovery", 2020)
//!
//! A place `p₁` is implicit (removing it does not change the language) if there are two other
//! places `p₂, p₃` of the model such that
//! - the token count of `p₁` is always the sum of those of `p₂` and `p₃`: every activity changes
//!   the tokens of `p₁` by the sum of what it changes in `p₂` and `p₃` (net effects, so a
//!   transition may move a token from `p₂` to `p₃` without touching `p₁`), and all three start
//!   and end empty, and
//! - every activity consuming from `p₁` also consumes from `p₂` or `p₃`, so whenever it is
//!   enabled, `p₁` holds a token.
//!
//! `p₃` may also be empty: a place is implicit if another one has the same net effect and
//! restricts all of its consumers (e.g., `(a,b|b,d)` next to `(a,b,c|b,c,d)`).
//!
//! This is the region criterion of the paper (Prop. 2): `p₃` is the place of the region
//! `x_{p₁} − x_{p₂}`, and the split of transitions into consuming and producing steps is what
//! the second condition expresses for self-loops. The check is structural, so it holds for any
//! noise threshold and for partial orders. Removing (or not adding) such places one at a time,
//! each time with respect to the current model, never changes the language: a place removed
//! earlier stays a non-negative combination of places of the final model.
//!
//! The paper additionally uses the log: if `p₂` and `p₃ = (•p₁ \ •p₂ | p₁• \ p₂•)` are both
//! smaller than `p₁` and `p₃` perfectly fits the log (i.e., `x_{p₁} ≥ x_{p₂}` along every
//! trace), the eST-Miner is guaranteed to find `p₃`, so `p₁` can be dropped before `p₃` is
//! found. This only holds if every perfectly fitting place within the limits is selected
//! (`τ = 1`, no place selection, no early stop), and only for this strictly smaller `p₃`, so
//! that the guarantees cannot depend on each other in a cycle.

use std::collections::{HashMap, HashSet};

use rayon::prelude::*;

use super::{act_set::ActSet, evaluation::evaluate_place, log::EstLog, place::Place};

/// Net effect of a place: activities only producing into it, activities only consuming from it
fn net_effect<const W: usize>(p: &Place<W>) -> (ActSet<W>, ActSet<W>) {
    (p.input.difference(p.output), p.output.difference(p.input))
}

/// The places of a model, indexed by their net effect
#[derive(Debug, Clone, Default)]
pub(crate) struct PlaceIndex<const W: usize> {
    places: Vec<Place<W>>,
    present: HashSet<Place<W>>,
    by_effect: HashMap<(ActSet<W>, ActSet<W>), Vec<Place<W>>>,
}

impl<const W: usize> PlaceIndex<W> {
    /// Index `places`
    pub(crate) fn new(places: impl IntoIterator<Item = Place<W>>) -> Self {
        let mut idx = PlaceIndex::default();
        for p in places {
            idx.insert(p);
        }
        idx
    }

    /// Add a place
    pub(crate) fn insert(&mut self, p: Place<W>) {
        if self.present.insert(p) {
            self.places.push(p);
            self.by_effect.entry(net_effect(&p)).or_default().push(p);
        }
    }

    /// Remove a place
    pub(crate) fn remove(&mut self, p: &Place<W>) {
        if self.present.remove(p) {
            self.places.retain(|q| q != p);
            if let Some(v) = self.by_effect.get_mut(&net_effect(p)) {
                v.retain(|q| q != p);
            }
        }
    }

    /// Whether `p` is in the model
    pub(crate) fn contains(&self, p: &Place<W>) -> bool {
        self.present.contains(p)
    }

    /// The places, in insertion order
    pub(crate) fn places(&self) -> &[Place<W>] {
        &self.places
    }

    fn with_effect(&self, effect: &(ActSet<W>, ActSet<W>)) -> &[Place<W>] {
        self.by_effect.get(effect).map_or(&[], |v| v.as_slice())
    }
}

/// Decides implicitness, caching replays of the difference places
pub(crate) struct ImplicitnessChecker<'a, const W: usize> {
    log: &'a dyn EstLog<W>,
    /// Whether every perfectly fitting candidate within the limits ends up in the model
    complete: bool,
    cache: HashMap<Place<W>, bool>,
}

impl<const W: usize> std::fmt::Debug for ImplicitnessChecker<'_, W> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ImplicitnessChecker")
            .field("complete", &self.complete)
            .field("cached", &self.cache.len())
            .finish()
    }
}

impl<'a, const W: usize> ImplicitnessChecker<'a, W> {
    /// A checker for `log`; `complete` as described in the [module documentation](self)
    pub(crate) fn new(log: &'a dyn EstLog<W>, complete: bool) -> Self {
        ImplicitnessChecker {
            log,
            complete,
            cache: HashMap::new(),
        }
    }

    /// Whether `p1` is implicit because of `p2` and some third place of `model`
    pub(crate) fn implied_by(
        &mut self,
        p1: &Place<W>,
        p2: &Place<W>,
        model: &PlaceIndex<W>,
    ) -> bool {
        let (log, cache) = (self.log, &mut self.cache);
        implied(p1, p2, model, self.complete, &mut |p3| {
            *cache
                .entry(*p3)
                .or_insert_with(|| evaluate_place(log, p3, 1.0).fitting)
        })
    }

    /// Whether `p1` is implicit with respect to the places of `model` (which may contain `p1`)
    pub(crate) fn is_implicit(&mut self, p1: &Place<W>, model: &PlaceIndex<W>) -> bool {
        model
            .places()
            .iter()
            .any(|p2| p2 != p1 && model.contains(p2) && self.implied_by(p1, p2, model))
    }

    /// For each of `places`, whether it is implicit with respect to `model`, decided in parallel
    /// (if `parallel`)
    ///
    /// Implicitness only depends on `model` through the places it contains, and removing places
    /// never makes a place implicit. So a place that is not implicit here is not implicit in any
    /// part of `model` either, and removals decided one at a time only need to recheck the
    /// flagged places.
    pub(crate) fn implicit_in(
        &mut self,
        places: &[Place<W>],
        model: &PlaceIndex<W>,
        parallel: bool,
    ) -> Vec<bool> {
        let (log, cache, complete) = (self.log, &self.cache, self.complete);
        // The cache is only read here; new replays are returned and added afterwards
        let check = |p1: &Place<W>| {
            let mut fresh = Vec::new();
            let mut fits = |p3: &Place<W>| {
                cache.get(p3).copied().unwrap_or_else(|| {
                    let f = evaluate_place(log, p3, 1.0).fitting;
                    fresh.push((*p3, f));
                    f
                })
            };
            let implicit = model
                .places()
                .iter()
                .any(|p2| p2 != p1 && implied(p1, p2, model, complete, &mut fits));
            (implicit, fresh)
        };
        let results: Vec<(bool, Vec<(Place<W>, bool)>)> = if parallel && places.len() > 1 {
            places.par_iter().map(check).collect()
        } else {
            places.iter().map(check).collect()
        };
        results
            .into_iter()
            .map(|(implicit, fresh)| {
                self.cache.extend(fresh);
                implicit
            })
            .collect()
    }
}

/// Whether `p1` is implicit because of `p2` and some third place of `model`; `fits` tells
/// whether a place fits the log perfectly (only asked if `complete`)
fn implied<const W: usize>(
    p1: &Place<W>,
    p2: &Place<W>,
    model: &PlaceIndex<W>,
    complete: bool,
    fits: &mut impl FnMut(&Place<W>) -> bool,
) -> bool {
    if p1 == p2 {
        return false;
    }
    let (pos1, neg1) = net_effect(p1);
    let (pos2, neg2) = net_effect(p2);
    // The net effect of p3 = p1 − p2 must be -1, 0 or 1 for every activity
    if pos1.intersects(neg2) || neg1.intersects(pos2) {
        return false;
    }
    let plus3 = pos1.difference(pos2).union(neg2.difference(neg1));
    let minus3 = neg1.difference(neg2).union(pos2.difference(pos1));
    // Consumers of p1 that do not consume from p2 have to consume from p3
    let cover = p1.output.difference(p2.output);
    if plus3.is_empty() && minus3.is_empty() && cover.is_empty() {
        // Same tokens as p2, which restricts every consumer of p1 already (p3 is empty)
        return true;
    }
    if model
        .with_effect(&(plus3, minus3))
        .iter()
        .any(|q| q != p1 && cover.is_subset(q.output))
    {
        return true;
    }
    // The paper's guarantee: a strictly smaller, perfectly fitting p3 will be found
    if complete && p2.input.is_subset(p1.input) && p2.output.is_subset(p1.output) {
        let p3 = Place::new(
            p1.input.difference(p2.input),
            p1.output.difference(p2.output),
        );
        return p3.is_valid() && fits(&p3);
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::discovery::case_centric::est_miner::{
        act_set::{Act, ActSet},
        evaluation::fitness::seq_log,
    };

    fn set(names: &[String], n: &[&str]) -> ActSet<2> {
        n.iter()
            .map(|x| names.iter().position(|a| a == x).unwrap() as Act)
            .collect()
    }

    #[test]
    fn sum_place_is_implicit() {
        let log = seq_log(&["a", "b", "c"], &[("a b c", 3)]);
        let names = log.activities().to_vec();
        let p = |i: &[&str], o: &[&str]| Place::new(set(&names, i), set(&names, o));
        let p1 = p(&["a", "b"], &["b", "c"]); // (a,b|b,c)
        let p2 = p(&["a"], &["b"]);
        let p3 = p(&["b"], &["c"]);
        // Not complete: requires p3 to be present
        let mut checker = ImplicitnessChecker::new(&log, false);
        assert!(!checker.implied_by(&p1, &p2, &PlaceIndex::new([p1, p2])));
        assert!(checker.implied_by(&p1, &p2, &PlaceIndex::new([p1, p2, p3])));
        // Complete: (b|c) fits perfectly, so it will be found
        let mut checker = ImplicitnessChecker::new(&log, true);
        assert!(checker.implied_by(&p1, &p2, &PlaceIndex::new([p1, p2])));
        // p2 is not implied by p1: it would need a negative place
        assert!(!checker.implied_by(&p2, &p1, &PlaceIndex::new([p1, p2, p3])));
    }

    #[test]
    fn tokens_may_move_between_the_parts() {
        // (a|e) is implied by (a|b) and (b|e): b moves the token, e consumes from (b|e)
        let log = seq_log(&["a", "b", "e"], &[("a b e", 1)]);
        let names = log.activities().to_vec();
        let p = |i: &[&str], o: &[&str]| Place::new(set(&names, i), set(&names, o));
        let (ae, ab, be) = (p(&["a"], &["e"]), p(&["a"], &["b"]), p(&["b"], &["e"]));
        let mut checker = ImplicitnessChecker::new(&log, false);
        assert!(checker.is_implicit(&ae, &PlaceIndex::new([ae, ab, be])));
        // Neither part is implied by the others
        assert!(!checker.is_implicit(&ab, &PlaceIndex::new([ae, ab, be])));
        assert!(!checker.is_implicit(&be, &PlaceIndex::new([ae, ab, be])));
        // (a,b|b,e) is too: b consumes from (a|b)
        let loop_place = p(&["a", "b"], &["b", "e"]);
        assert!(checker.is_implicit(&loop_place, &PlaceIndex::new([loop_place, ab, be])));
        // ... but not by (a|e) and a pure self-loop: b would need a token in (a|e)
        assert!(!checker.is_implicit(&loop_place, &PlaceIndex::new([loop_place, ae])));
    }

    #[test]
    fn checking_many_places_agrees_with_one_at_a_time() {
        let log = seq_log(&["a", "b", "c", "e"], &[("a b e", 2), ("a c b e", 1)]);
        let names = log.activities().to_vec();
        let p = |i: &[&str], o: &[&str]| Place::new(set(&names, i), set(&names, o));
        let places = [
            p(&["a"], &["e"]),
            p(&["a"], &["b"]),
            p(&["b"], &["e"]),
            p(&["a", "b"], &["b", "e"]),
            p(&["a", "c"], &["b", "e"]),
            p(&["a"], &["b", "c"]),
            p(&["c"], &["b"]),
        ];
        let model = PlaceIndex::new(places);
        for complete in [false, true] {
            for parallel in [false, true] {
                let mut checker = ImplicitnessChecker::new(&log, complete);
                let many = checker.implicit_in(&places, &model, parallel);
                let mut fresh = ImplicitnessChecker::new(&log, complete);
                let one: Vec<bool> = places
                    .iter()
                    .map(|q| fresh.is_implicit(q, &model))
                    .collect();
                assert_eq!(many, one, "complete: {complete}, parallel: {parallel}");
                assert!(one.iter().any(|&x| x));
                // The replays of the parallel check are cached
                assert_eq!(checker.cache.len(), fresh.cache.len());
            }
        }
    }

    #[test]
    fn region_paper_fig_1_needs_weight_two() {
        // L = 10·<t1,t2,t3,t4>: the difference of (t1,t2|t3,t4) and (t1|t2) needs an arc of
        // weight 2 from t2
        let log = seq_log(&["t1", "t2", "t3", "t4"], &[("t1 t2 t3 t4", 10)]);
        let names = log.activities().to_vec();
        let p = |i: &[&str], o: &[&str]| Place::new(set(&names, i), set(&names, o));
        let p1 = p(&["t1", "t2"], &["t3", "t4"]);
        let p2 = p(&["t1"], &["t2"]);
        let all = [p1, p2, p(&["t2"], &["t3", "t4"])];
        let mut checker = ImplicitnessChecker::new(&log, true);
        assert!(!checker.implied_by(&p1, &p2, &PlaceIndex::new(all)));
    }
}
