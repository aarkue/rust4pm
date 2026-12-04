//! Composition of fitting places into the intermediate result
//!
//! Following the `SPECpp` framework, composers form a chain: each one deliberates about a
//! proposed fitting place and passes it on only if it accepts it. A place accepted by all of
//! them is added; each composer may then revoke earlier places (e.g., places that became
//! implicit). A composer may also defer a place, keeping it for re-evaluation later.
//!
//! Composition depends on the order in which places are proposed, so it always runs
//! sequentially, in the canonical order of the traversal.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use super::{evaluation::PlaceEvaluation, place::Place};

pub(crate) mod cpr;
pub(crate) mod delta;
pub(crate) mod etc;

/// Index of a place in a [`PlaceSet`]
pub(crate) type PlaceId = usize;

/// A fitting place with its evaluation
#[derive(Debug, Clone)]
pub(crate) struct Candidate<const W: usize> {
    /// The place
    pub(crate) place: Place<W>,
    /// Its evaluation (complete, since the place is fitting)
    pub(crate) eval: PlaceEvaluation,
}

/// The intermediate result: the currently selected places
#[derive(Debug, Default)]
pub(crate) struct PlaceSet<const W: usize> {
    entries: Vec<Option<Candidate<W>>>,
    index: HashMap<Place<W>, PlaceId>,
}

impl<const W: usize> PlaceSet<W> {
    /// Add a candidate, returning its id
    pub(crate) fn insert(&mut self, c: Candidate<W>) -> PlaceId {
        let id = self.entries.len();
        self.index.insert(c.place, id);
        self.entries.push(Some(c));
        id
    }

    /// Remove a place
    pub(crate) fn remove(&mut self, id: PlaceId) -> Option<Candidate<W>> {
        let c = self.entries.get_mut(id)?.take()?;
        self.index.remove(&c.place);
        Some(c)
    }

    /// The candidate with id `id`, if still selected
    pub(crate) fn get(&self, id: PlaceId) -> Option<&Candidate<W>> {
        self.entries.get(id)?.as_ref()
    }

    /// Whether `place` is selected
    pub(crate) fn contains(&self, place: &Place<W>) -> bool {
        self.index.contains_key(place)
    }

    /// The id of `place`, if selected
    #[allow(unused)]
    pub(crate) fn id_of(&self, place: &Place<W>) -> Option<PlaceId> {
        self.index.get(place).copied()
    }

    /// Selected places in insertion order
    pub(crate) fn iter(&self) -> impl Iterator<Item = (PlaceId, &Candidate<W>)> {
        self.entries
            .iter()
            .enumerate()
            .filter_map(|(id, c)| c.as_ref().map(|c| (id, c)))
    }

    /// Number of selected places
    pub(crate) fn len(&self) -> usize {
        self.index.len()
    }

    /// The selected places in insertion order
    pub(crate) fn into_candidates(self) -> Vec<Candidate<W>> {
        self.entries.into_iter().flatten().collect()
    }
}

/// Decision of a composer about a proposed place
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Decision {
    /// Pass the place on (and add it if all composers accept)
    Accept,
    /// Discard the place
    Reject,
    /// Keep the place for re-evaluation ([`Composer::defer`])
    Defer,
}

/// State of the search the composers may depend on
#[derive(Debug, Clone, Copy)]
pub(crate) struct ComposeContext {
    /// Current depth (level) of the candidate traversal
    pub(crate) depth: usize,
}

/// One link of the composer chain
pub(crate) trait Composer<const W: usize>: Send {
    /// Decide about `cand`, given the current places
    fn deliberate(
        &mut self,
        cand: &Candidate<W>,
        places: &PlaceSet<W>,
        ctx: &ComposeContext,
    ) -> Decision;
    /// `id` was added to `places`. Returns places to revoke.
    fn accepted(
        &mut self,
        _id: PlaceId,
        _places: &PlaceSet<W>,
        _ctx: &ComposeContext,
    ) -> Vec<PlaceId> {
        Vec::new()
    }
    /// `cand` was removed from the places (revoked)
    fn removed(&mut self, _cand: &Candidate<W>, _places: &PlaceSet<W>) {}
    /// Keep `cand`, which this composer deferred
    fn defer(&mut self, _cand: Candidate<W>) {}
    /// Take all deferred places for re-evaluation
    fn take_deferred(&mut self) -> Vec<Candidate<W>> {
        Vec::new()
    }
    /// Whether this composer would reject `place` and every place below it in the candidate
    /// tree, given the current places (the traversal then skips them)
    fn excludes(&self, _place: &Place<W>) -> bool {
        false
    }
    /// Whether the search should stop (e.g., because the model is precise enough)
    fn should_stop(&self) -> bool {
        false
    }
    /// The model's precision, if this composer tracks it
    fn precision(&self) -> Option<f64> {
        None
    }
}

/// Counters of the composition
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct CompositionCounts {
    pub(crate) proposed: u64,
    pub(crate) accepted: u64,
    pub(crate) rejected: u64,
    pub(crate) deferred: u64,
    pub(crate) revoked: u64,
}

/// The composer chain and the places it selected
pub(crate) struct Composition<'a, const W: usize> {
    places: PlaceSet<W>,
    chain: Vec<Box<dyn Composer<W> + 'a>>,
    pub(crate) counts: CompositionCounts,
    pub(crate) time: Duration,
}

impl<const W: usize> std::fmt::Debug for Composition<'_, W> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Composition")
            .field("places", &self.places.len())
            .field("composers", &self.chain.len())
            .field("counts", &self.counts)
            .finish()
    }
}

impl<'a, const W: usize> Composition<'a, W> {
    /// A composition with the given chain (an empty chain accepts every fitting place)
    pub(crate) fn new(chain: Vec<Box<dyn Composer<W> + 'a>>) -> Self {
        Composition {
            places: PlaceSet::default(),
            chain,
            counts: CompositionCounts::default(),
            time: Duration::ZERO,
        }
    }

    /// Propose a fitting place
    pub(crate) fn propose(&mut self, cand: Candidate<W>, ctx: &ComposeContext) -> Decision {
        let started = Instant::now();
        let d = self.propose_inner(cand, ctx);
        self.time += started.elapsed();
        d
    }

    fn propose_inner(&mut self, cand: Candidate<W>, ctx: &ComposeContext) -> Decision {
        self.counts.proposed += 1;
        if self.places.contains(&cand.place) {
            self.counts.rejected += 1;
            return Decision::Reject;
        }
        for i in 0..self.chain.len() {
            match self.chain[i].deliberate(&cand, &self.places, ctx) {
                Decision::Accept => {}
                Decision::Reject => {
                    self.counts.rejected += 1;
                    return Decision::Reject;
                }
                Decision::Defer => {
                    self.counts.deferred += 1;
                    self.chain[i].defer(cand);
                    return Decision::Defer;
                }
            }
        }
        self.counts.accepted += 1;
        let id = self.places.insert(cand);
        // Revocations of one composer take effect before the next composer looks at the places
        for i in 0..self.chain.len() {
            let revoked = self.chain[i].accepted(id, &self.places, ctx);
            for r in revoked {
                if let Some(c) = self.places.remove(r) {
                    self.counts.revoked += 1;
                    for comp in self.chain.iter_mut() {
                        comp.removed(&c, &self.places);
                    }
                }
            }
        }
        Decision::Accept
    }

    /// Re-propose all deferred places (e.g., when the traversal reaches a new level)
    pub(crate) fn revisit(&mut self, ctx: &ComposeContext) {
        for i in 0..self.chain.len() {
            let deferred = self.chain[i].take_deferred();
            for cand in deferred {
                // Re-proposals are not counted as new proposals or deferrals
                self.counts.proposed -= 1;
                if self.propose(cand, ctx) == Decision::Defer {
                    self.counts.deferred -= 1;
                }
                if self.should_stop() {
                    // Keep the remaining deferred places out of the result
                    return;
                }
            }
        }
    }

    /// Whether a composer would reject `place` and every place below it in the candidate tree
    pub(crate) fn excludes(&self, place: &Place<W>) -> bool {
        self.chain.iter().any(|c| c.excludes(place))
    }

    /// Whether a composer asks to stop the search
    pub(crate) fn should_stop(&self) -> bool {
        self.chain.iter().any(|c| c.should_stop())
    }

    /// The model's precision, if tracked
    pub(crate) fn precision(&self) -> Option<f64> {
        self.chain.iter().find_map(|c| c.precision())
    }

    #[cfg(test)]
    /// The selected places
    pub(crate) fn places(&self) -> &PlaceSet<W> {
        &self.places
    }

    /// Finish, returning the selected places
    pub(crate) fn finish(self) -> Vec<Candidate<W>> {
        self.places.into_candidates()
    }
}
