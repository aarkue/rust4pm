//! Merging of places that only differ in self-loops (Mannel & van der Aalst, 2024, Sec. 4)
//!
//! Places `(I ∪ A₁ | O ∪ A₁)` and `(I ∪ A₂ | O ∪ A₂)` with the same non-looping activities
//! always hold the same number of tokens, so they are replaced by `(I ∪ A₁ ∪ A₂ | O ∪ A₁ ∪ A₂)`
//! without changing the behavior. This mostly matters with a depth limit, where the merged
//! place itself may not have been a candidate.

use std::collections::BTreeMap;

use super::{super::act_set::ActSet, super::place::Place, Model, PostContext, PostProcessor};

/// Merges places with the same non-looping activities
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct SelfLoopMerge;

impl<const W: usize> PostProcessor<W> for SelfLoopMerge {
    fn apply(&self, model: Model<W>, _ctx: &PostContext<'_, W>) -> Model<W> {
        // (I \ O, O \ I) -> union of the self-loops; keep the order of first appearance
        let mut loops: BTreeMap<(ActSet<W>, ActSet<W>), (usize, ActSet<W>)> = BTreeMap::new();
        for (i, p) in model.places.iter().enumerate() {
            let key = (p.input.difference(p.output), p.output.difference(p.input));
            let l = p.input.intersection(p.output);
            loops
                .entry(key)
                .and_modify(|(_, acc)| *acc = acc.union(l))
                .or_insert((i, l));
        }
        let mut merged: Vec<(usize, Place<W>)> = loops
            .into_iter()
            .map(|((i, o), (first, l))| (first, Place::new(i.union(l), o.union(l))))
            .collect();
        merged.sort_by_key(|(first, _)| *first);
        Model {
            places: merged.into_iter().map(|(_, p)| p).collect(),
            removed_activities: model.removed_activities,
        }
    }
}
