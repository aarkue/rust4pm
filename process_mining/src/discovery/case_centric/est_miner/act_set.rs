//! Small activity sets as a 128-bit mask
//!
//! The eST-Miner replays every candidate place on every trace variant, so set membership is on
//! the hottest path. A single `u128` covers up to [`MAX_ACTIVITIES`] activities, including the
//! artificial start and end activities.

/// Maximal number of activities (including the artificial start and end activities)
pub(crate) const MAX_ACTIVITIES: usize = 128;

/// Index of an activity
pub(crate) type Act = u8;

/// A set of activities, stored as a bit mask
#[derive(Clone, Copy, PartialEq, Eq, Hash, Default, PartialOrd, Ord)]
pub(crate) struct ActSet(pub(crate) u128);

impl std::fmt::Debug for ActSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_set().entries(self.iter()).finish()
    }
}

impl ActSet {
    /// The empty set
    pub(crate) const EMPTY: ActSet = ActSet(0);

    /// The set containing only `a`
    #[inline]
    pub(crate) fn singleton(a: Act) -> Self {
        ActSet(1u128 << a)
    }

    /// Whether `a` is in the set
    #[inline]
    pub(crate) fn contains(self, a: Act) -> bool {
        self.0 & (1u128 << a) != 0
    }

    /// The set with `a` added
    #[inline]
    pub(crate) fn with(self, a: Act) -> Self {
        ActSet(self.0 | (1u128 << a))
    }

    /// The set with `a` removed
    #[cfg(test)]
    #[inline]
    pub(crate) fn without(self, a: Act) -> Self {
        ActSet(self.0 & !(1u128 << a))
    }

    /// Union
    #[inline]
    pub(crate) fn union(self, other: Self) -> Self {
        ActSet(self.0 | other.0)
    }

    /// Intersection
    #[inline]
    pub(crate) fn intersection(self, other: Self) -> Self {
        ActSet(self.0 & other.0)
    }

    /// Difference (`self \ other`)
    #[inline]
    pub(crate) fn difference(self, other: Self) -> Self {
        ActSet(self.0 & !other.0)
    }

    /// Whether every element of `self` is in `other`
    #[inline]
    pub(crate) fn is_subset(self, other: Self) -> bool {
        self.0 & !other.0 == 0
    }

    /// Whether the set is empty
    #[inline]
    pub(crate) fn is_empty(self) -> bool {
        self.0 == 0
    }

    /// Whether the two sets share an element
    #[inline]
    pub(crate) fn intersects(self, other: Self) -> bool {
        self.0 & other.0 != 0
    }

    /// Number of elements
    #[inline]
    pub(crate) fn len(self) -> usize {
        self.0.count_ones() as usize
    }

    /// Elements in ascending index order
    pub(crate) fn iter(self) -> impl Iterator<Item = Act> {
        let mut rest = self.0;
        std::iter::from_fn(move || {
            if rest == 0 {
                None
            } else {
                let a = rest.trailing_zeros() as Act;
                rest &= rest - 1;
                Some(a)
            }
        })
    }
}

impl FromIterator<Act> for ActSet {
    fn from_iter<T: IntoIterator<Item = Act>>(iter: T) -> Self {
        iter.into_iter().fold(ActSet::EMPTY, ActSet::with)
    }
}

/// A set of trace variants, stored as a bit vector
#[derive(Clone, PartialEq, Eq, Hash, Debug, Default)]
pub(crate) struct VariantSet {
    words: Vec<u64>,
}

impl VariantSet {
    /// The empty set over `n` variants
    pub(crate) fn new(n: usize) -> Self {
        VariantSet {
            words: vec![0; n.div_ceil(64)],
        }
    }

    /// Add variant `i`
    #[inline]
    pub(crate) fn insert(&mut self, i: usize) {
        self.words[i / 64] |= 1u64 << (i % 64);
    }

    /// Whether variant `i` is in the set
    #[inline]
    pub(crate) fn contains(&self, i: usize) -> bool {
        self.words[i / 64] & (1u64 << (i % 64)) != 0
    }

    /// Variants in ascending order
    pub(crate) fn iter(&self) -> impl Iterator<Item = usize> + '_ {
        self.words.iter().enumerate().flat_map(|(w, &word)| {
            let mut rest = word;
            std::iter::from_fn(move || {
                if rest == 0 {
                    None
                } else {
                    let b = rest.trailing_zeros() as usize;
                    rest &= rest - 1;
                    Some(w * 64 + b)
                }
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn act_set_operations() {
        let s: ActSet = [1, 5, 127].into_iter().collect();
        assert!(s.contains(5) && s.contains(127) && !s.contains(0));
        assert_eq!(s.len(), 3);
        assert_eq!(s.iter().collect::<Vec<_>>(), vec![1, 5, 127]);
        assert!(ActSet::singleton(5).is_subset(s));
        assert_eq!(s.without(5).len(), 2);
        assert_eq!(
            s.difference(ActSet::singleton(1)),
            [5, 127].into_iter().collect()
        );
    }

    #[test]
    fn variant_set_operations() {
        let mut v = VariantSet::new(130);
        v.insert(0);
        v.insert(64);
        v.insert(129);
        assert!(v.contains(64) && !v.contains(63));
        assert_eq!(v.iter().collect::<Vec<_>>(), vec![0, 64, 129]);
    }
}
