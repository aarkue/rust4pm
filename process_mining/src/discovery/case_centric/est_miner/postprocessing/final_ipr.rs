//! Final implicit place removal (Mannel, Bergenthum & van der Aalst, 2020, "FPR")
//!
//! Places are checked one at a time against the remaining places, from the most complex to the
//! simplest one. See [`implicit`](super::super::implicit) for the criterion.

use super::{
    super::implicit::{ImplicitnessChecker, PlaceIndex},
    Model, PostContext, PostProcessor,
};

/// Removes implicit places after the search
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct FinalIpr;

impl<const W: usize> PostProcessor<W> for FinalIpr {
    fn apply(&self, model: Model<W>, ctx: &PostContext<'_, W>) -> Model<W> {
        let mut checker = ImplicitnessChecker::new(ctx.log, ctx.complete);
        let mut order: Vec<usize> = (0..model.places.len()).collect();
        order.sort_by_key(|&i| (std::cmp::Reverse(model.places[i].depth()), model.places[i]));
        let mut present = PlaceIndex::new(model.places.iter().copied());
        for i in order {
            let p1 = model.places[i];
            if checker.is_implicit(&p1, &present) {
                present.remove(&p1);
            }
        }
        Model {
            places: model
                .places
                .into_iter()
                .filter(|p| present.contains(p))
                .collect(),
            removed_activities: model.removed_activities,
        }
    }
}
