//! Removal of dead activities (Mannel & van der Aalst, 2024, Sec. 6.2)
//!
//! With delta place selection, the net is only guaranteed to replay the traces all selected
//! places can replay. Activities that occur in none of them may never be enabled, so they are
//! removed with their arcs. A place left without ingoing or outgoing activities is dropped.

use super::{
    super::act_set::{Act, ActSet},
    Model, PostContext, PostProcessor,
};

/// Removes activities that occur in no trace the model can replay
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct DeadActivityRemoval;

impl<const W: usize> PostProcessor<W> for DeadActivityRemoval {
    fn apply(&self, model: Model<W>, ctx: &PostContext<'_, W>) -> Model<W> {
        let log = ctx.log;
        let mut alive = ActSet::singleton(log.start()).with(log.end());
        for v in 0..log.num_variants() {
            if model.places.iter().all(|p| {
                log.replay(v, p).fitting() || !log.contains()[v].intersects(p.activities())
            }) {
                alive = alive.union(log.contains()[v]);
            }
        }
        let all: ActSet<W> = (0..log.num_activities() as Act).collect();
        let dead = all.difference(alive).union(model.removed_activities);
        if dead.is_empty() {
            return model;
        }
        let places = model
            .places
            .into_iter()
            .filter_map(|mut p| {
                p.input = p.input.difference(dead);
                p.output = p.output.difference(dead);
                p.is_valid().then_some(p)
            })
            .collect::<Vec<_>>();
        let mut places_dedup = Vec::with_capacity(places.len());
        for p in places {
            if !places_dedup.contains(&p) {
                places_dedup.push(p);
            }
        }
        Model {
            places: places_dedup,
            removed_activities: dead,
        }
    }
}
