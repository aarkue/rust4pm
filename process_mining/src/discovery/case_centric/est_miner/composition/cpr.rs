//! Concurrent implicit place removal (Mannel, Bergenthum & van der Aalst, 2020, "CPR")
//!
//! A proposed place is rejected if it is implicit with respect to the selected places, and
//! selected places that become implicit through the new place are revoked. This keeps the
//! intermediate model small. See [`implicit`](super::super::implicit) for the criterion.
//!
//! Revocations are decided one at a time against the remaining places: two places may each be
//! implied by the other one, but not both can go.

use super::{
    super::{
        implicit::{ImplicitnessChecker, PlaceIndex},
        log::EstLog,
    },
    Candidate, ComposeContext, Composer, Decision, PlaceId, PlaceSet,
};

/// Rejects implicit places and revokes places made implicit
#[derive(Debug)]
pub(crate) struct ConcurrentIpr<'a, const W: usize> {
    checker: ImplicitnessChecker<'a, W>,
    /// The selected places, kept in sync through `accepted` and `removed`
    model: PlaceIndex<W>,
}

impl<'a, const W: usize> ConcurrentIpr<'a, W> {
    /// A composer for `log`; `complete` as in [`ImplicitnessChecker::new`]
    pub(crate) fn new(log: &'a dyn EstLog<W>, complete: bool) -> Self {
        ConcurrentIpr {
            checker: ImplicitnessChecker::new(log, complete),
            model: PlaceIndex::default(),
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
        let mut revoke = Vec::new();
        for (qid, q) in places.iter() {
            // Only places sharing an activity with the new one are rechecked: this keeps the
            // cost per insertion linear-ish, and a missed revocation only leaves an implicit
            // place for the final pass
            if qid != id
                && q.place.activities().intersects(new.activities())
                && self.checker.is_implicit(&q.place, &self.model)
            {
                self.model.remove(&q.place);
                revoke.push(qid);
            }
        }
        revoke
    }

    fn removed(&mut self, cand: &Candidate<W>, _places: &PlaceSet<W>) {
        self.model.remove(&cand.place);
    }
}
