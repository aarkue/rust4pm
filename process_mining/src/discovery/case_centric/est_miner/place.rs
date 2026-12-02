//! Candidate places `(I|O)`

use super::act_set::ActSet;

/// An intermediate place, given by its ingoing activities `I` and outgoing activities `O`
///
/// Places are unmarked and unweighted, so they are fully determined by these two sets.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Debug)]
pub(crate) struct Place<const W: usize> {
    /// Ingoing activities `•p`
    pub(crate) input: ActSet<W>,
    /// Outgoing activities `p•`
    pub(crate) output: ActSet<W>,
}

impl<const W: usize> Place<W> {
    /// The place `(input|output)`
    pub(crate) fn new(input: ActSet<W>, output: ActSet<W>) -> Self {
        Place { input, output }
    }

    /// Depth in the candidate tree, `|I| + |O|`
    pub(crate) fn depth(&self) -> usize {
        self.input.len() + self.output.len()
    }

    /// All activities connected to the place, `I ∪ O`
    pub(crate) fn activities(&self) -> ActSet<W> {
        self.input.union(self.output)
    }

    /// Both sides are non-empty
    pub(crate) fn is_valid(&self) -> bool {
        !self.input.is_empty() && !self.output.is_empty()
    }

    /// The activity names of both sides, each sorted by name
    pub(crate) fn names(&self, names: &[String]) -> (Vec<String>, Vec<String>) {
        let side = |s: ActSet<W>| {
            let mut v: Vec<String> = s.iter().map(|a| names[a as usize].clone()).collect();
            v.sort();
            v
        };
        (side(self.input), side(self.output))
    }

    /// Human-readable form `(a,b|c)`
    #[allow(unused)]
    pub(crate) fn display(&self, names: &[String]) -> String {
        let (i, o) = self.names(names);
        format!("({}|{})", i.join(","), o.join(","))
    }
}
