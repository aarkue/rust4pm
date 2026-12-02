//! Behavioral abstractions: the facts a log shows, the cells each fact needs to be visible, and
//! when visible facts entail a fact.
//!
//! A new abstraction implements [`Abstraction`] and is passed to
//! [`reflow_with`](super::reflow_with), or gets a variant of [`AbstractionKind`] to be selectable
//! by name.

use std::collections::{HashMap, HashSet};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::links::Composition;
use super::log::{Act, Cell, LogView, Ot, Traces};

/// The kind of a fact, e.g., [`FactKind::ORDER`].
///
/// The search covers a fact by any fact of the same kind about the same activities, so two
/// abstractions that mean different things must use different kinds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FactKind(pub &'static str);

impl FactKind {
    /// The first activity precedes the second.
    pub const ORDER: FactKind = FactKind("order");
}

/// A fact one object type shows about two activities.
///
/// The type shows the fact only while it flows at both activities. A fact about a single
/// activity lists it twice.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Fact {
    /// What the fact states.
    pub kind: FactKind,
    /// The type that shows the fact, as an index into
    /// [`AbstractionInput::object_types`].
    pub object_type: usize,
    /// The activities, as indices into [`AbstractionInput::activities`].
    pub activities: [usize; 2],
}

impl Fact {
    /// The cells the fact needs to be visible, `(activity, object type)`, one or two.
    pub fn cells(&self) -> impl Iterator<Item = (usize, usize)> {
        let [a, b] = self.activities;
        let t = self.object_type;
        std::iter::once((a, t)).chain((b != a).then_some((b, t)))
    }
}

/// What an abstraction reads: the activities, object types, candidate cells, and the events of
/// every object.
pub struct AbstractionInput<'a> {
    pub(crate) view: &'a LogView,
    pub(crate) traces: &'a Traces,
    pub(crate) candidates: &'a HashSet<Cell>,
    pub(crate) only_type: Option<Ot>,
}

impl std::fmt::Debug for AbstractionInput<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AbstractionInput")
            .field("activities", &self.view.activities)
            .field("object_types", &self.view.types)
            .finish_non_exhaustive()
    }
}

impl AbstractionInput<'_> {
    /// Activity names, sorted. Facts refer to activities by index into this.
    pub fn activities(&self) -> &[String] {
        &self.view.activities
    }

    /// Object type names, sorted. Facts refer to object types by index into this.
    pub fn object_types(&self) -> &[String] {
        &self.view.types
    }

    /// The object types to extract facts for, all or a single one.
    pub fn types(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.view.types.len()).filter(|t| self.only_type.is_none_or(|o| o == *t))
    }

    /// Whether `(activity, object_type)` is a candidate cell. Facts must only need candidate cells.
    pub fn is_candidate(&self, activity: usize, object_type: usize) -> bool {
        self.candidates.contains(&(activity, object_type))
    }

    /// The events of every object of a type, each as `(timestamp in milliseconds, activity)`
    /// pairs in order. Ties are ordered by activity and then event id.
    pub fn traces(&self, object_type: usize) -> impl Iterator<Item = &[(i64, usize)]> + '_ {
        self.view.objects_of_type[object_type]
            .iter()
            .map(|o| self.traces.of(*o))
    }
}

/// Decides which facts a set of visible facts entails.
pub trait Entailment {
    /// Whether the visible facts entail `fact`.
    ///
    /// Must hold for every visible fact (reflexive), and keep holding when more facts become
    /// visible (monotone).
    fn entails(&self, fact: &Fact) -> bool;
}

/// A behavioral abstraction: which facts a log shows, and when facts entail a fact.
pub trait Abstraction: Sync {
    /// The facts the log shows over its candidate cells, for the types of
    /// [`AbstractionInput::types`]. A fact that needs a non-candidate cell is ignored.
    fn facts(&self, input: &AbstractionInput<'_>) -> Vec<Fact>;

    /// How facts of `kind` follow from visible facts. By default, a fact is entailed only by
    /// itself.
    fn composition(&self, _kind: FactKind) -> Composition {
        Composition::Visible
    }

    /// The facts a path for a fact of `kind` may step along: by default facts of `kind` itself.
    /// Each kind appears at most once. A step's fact must state, for its type, at least what a
    /// fact of `kind` states, so that the rule of [`Abstraction::composition`] stays sound.
    fn steps(&self, kind: FactKind) -> Vec<Step> {
        vec![Step {
            kind,
            reversed: false,
        }]
    }
}

/// A kind of fact a path may step along, see [`Abstraction::steps`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Step {
    /// The kind of the step's facts.
    pub kind: FactKind,
    /// Whether a step fact lists its activities in the opposite order of the fact the path is
    /// for, e.g., a precedence `(t, x, y)` stepping from `y` to `x` toward a coexistence.
    pub reversed: bool,
}

/// The abstractions Reflow can select by name.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum AbstractionKind {
    /// [`OrderingAbstraction`].
    #[default]
    Ordering,
}

impl AbstractionKind {
    /// The abstraction of this kind.
    pub fn abstraction(self) -> Box<dyn Abstraction> {
        match self {
            AbstractionKind::Ordering => Box::new(OrderingAbstraction),
        }
    }
}

/// The ordering abstraction.
///
/// An object votes for `(a, b)` when its first `a` event is strictly before its last `b` event.
/// A type orders `(a, b)` when one of its objects votes for it and none for `(b, a)`. Visible
/// orderings entail an ordering along a path whose events the objects connect
/// ([`Composition::Before`]).
#[derive(Debug, Clone, Copy, Default)]
pub struct OrderingAbstraction;

impl Abstraction for OrderingAbstraction {
    fn facts(&self, input: &AbstractionInput<'_>) -> Vec<Fact> {
        let n = input.activities().len();
        let mut out = Vec::new();
        for t in input.types() {
            let mut votes = vec![false; n * n];
            let mut bounds: Vec<(Act, i64, i64)> = Vec::new();
            for trace in input.traces(t) {
                bounds.clear();
                for (ts, a) in trace {
                    match bounds.iter_mut().find(|(x, _, _)| x == a) {
                        Some(b) => {
                            b.1 = b.1.min(*ts);
                            b.2 = b.2.max(*ts);
                        }
                        None => bounds.push((*a, *ts, *ts)),
                    }
                }
                for (x, first, _) in &bounds {
                    for (y, _, last) in &bounds {
                        if x != y && first < last {
                            votes[x * n + y] = true;
                        }
                    }
                }
            }
            for x in 0..n {
                for y in 0..n {
                    if votes[x * n + y]
                        && !votes[y * n + x]
                        && input.is_candidate(x, t)
                        && input.is_candidate(y, t)
                    {
                        out.push(Fact {
                            kind: FactKind::ORDER,
                            object_type: t,
                            activities: [x, y],
                        });
                    }
                }
            }
        }
        out
    }

    fn composition(&self, kind: FactKind) -> Composition {
        if kind == FactKind::ORDER {
            Composition::Before
        } else {
            Composition::Visible
        }
    }
}

/// Facts grouped by kind and activities.
pub(crate) fn by_statement(facts: &[Fact]) -> HashMap<(FactKind, [usize; 2]), Vec<usize>> {
    let mut out: HashMap<(FactKind, [usize; 2]), Vec<usize>> = HashMap::new();
    for (i, f) in facts.iter().enumerate() {
        out.entry((f.kind, f.activities)).or_default().push(i);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fact_about_one_activity_needs_one_cell() {
        let f = Fact {
            kind: FactKind("repeats"),
            object_type: 2,
            activities: [3, 3],
        };
        assert_eq!(f.cells().collect::<Vec<_>>(), vec![(3, 2)]);
    }
}
