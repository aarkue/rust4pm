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
pub(crate) struct ConcurrentIpr<'a> {
    checker: ImplicitnessChecker<'a>,
}

impl<'a> ConcurrentIpr<'a> {
    /// A composer for `log`; `complete` as in [`ImplicitnessChecker::new`]
    pub(crate) fn new(log: &'a dyn EstLog, complete: bool) -> Self {
        ConcurrentIpr {
            checker: ImplicitnessChecker::new(log, complete),
        }
    }
}

fn index(places: &PlaceSet) -> PlaceIndex {
    PlaceIndex::new(places.iter().map(|(_, c)| c.place))
}

impl Composer for ConcurrentIpr<'_> {
    fn deliberate(
        &mut self,
        cand: &Candidate,
        places: &PlaceSet,
        _ctx: &ComposeContext,
    ) -> Decision {
        if self.checker.is_implicit(&cand.place, &index(places)) {
            Decision::Reject
        } else {
            Decision::Accept
        }
    }

    fn accepted(&mut self, id: PlaceId, places: &PlaceSet, _ctx: &ComposeContext) -> Vec<PlaceId> {
        let new = places.get(id).unwrap().place;
        let mut model = index(places);
        let mut revoke = Vec::new();
        for (qid, q) in places.iter() {
            if qid != id && self.checker.is_implicit(&q.place, &model) {
                model.remove(&q.place);
                revoke.push(qid);
            }
        }
        debug_assert!(model.contains(&new));
        revoke
    }
}
