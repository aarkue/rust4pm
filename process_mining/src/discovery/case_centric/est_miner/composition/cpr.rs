//! Concurrent implicit place removal (Mannel, Bergenthum & van der Aalst, 2020, "CPR")
//!
//! A proposed place is rejected if it is implicit with respect to the selected places, and
//! selected places that become implicit through the new place are revoked. This keeps the
//! intermediate model small. See [`implicit`](super::super::implicit) for the criterion.
//!
//! Revocations are decided one at a time against the remaining places: two places may each be
//! implied by the other one, but not both can go. Since removing places never makes a place
//! implicit, the affected places are first checked against the whole model in parallel, and only
//! those found implicit are decided one at a time.

use super::{
    super::{
        implicit::{ImplicitnessChecker, PlaceIndex},
        log::EstLog,
        place::Place,
    },
    Candidate, ComposeContext, Composer, Decision, PlaceId, PlaceSet,
};

/// Rejects implicit places and revokes places made implicit
#[derive(Debug)]
pub(crate) struct ConcurrentIpr<'a, const W: usize> {
    checker: ImplicitnessChecker<'a, W>,
    /// The selected places, kept in sync through `accepted` and `removed`
    model: PlaceIndex<W>,
    /// Recheck affected places in parallel
    parallel: bool,
}

impl<'a, const W: usize> ConcurrentIpr<'a, W> {
    /// A composer for `log`; `complete` as in [`ImplicitnessChecker::new`]
    pub(crate) fn new(log: &'a dyn EstLog<W>, complete: bool, parallel: bool) -> Self {
        ConcurrentIpr {
            checker: ImplicitnessChecker::new(log, complete),
            model: PlaceIndex::default(),
            parallel,
        }
    }
}

impl<const W: usize> Composer<W> for ConcurrentIpr<'_, W> {
    fn deliberate(
        &mut self,
        cand: &Candidate<W>,
        _places: &PlaceSet<W>,
        _ctx: &ComposeContext,
    ) -> Decision {
        if self.checker.is_implicit(&cand.place, &self.model) {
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
        let new = places.get(id).unwrap().place;
        self.model.insert(new);
        // Only places sharing an activity with the new one are rechecked: this keeps the cost
        // per insertion linear-ish, and a missed revocation only leaves an implicit place for
        // the final pass
        let (ids, affected): (Vec<PlaceId>, Vec<Place<W>>) = places
            .iter()
            .filter(|(qid, q)| *qid != id && q.place.activities().intersects(new.activities()))
            .map(|(qid, q)| (qid, q.place))
            .unzip();
        let flagged = self
            .checker
            .implicit_in(&affected, &self.model, self.parallel);
        let mut revoke = Vec::new();
        for ((qid, q), flagged) in ids.into_iter().zip(&affected).zip(flagged) {
            // The model may have lost places since: decide again
            if flagged && (revoke.is_empty() || self.checker.is_implicit(q, &self.model)) {
                self.model.remove(q);
                revoke.push(qid);
            }
        }
        revoke
    }

    fn removed(&mut self, cand: &Candidate<W>, _places: &PlaceSet<W>) {
        self.model.remove(&cand.place);
    }
}
