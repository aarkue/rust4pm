//! Activity sets as fixed-width bit masks
//!
//! The eST-Miner replays every candidate place on every trace variant, so set membership is on
//! the hottest path. An [`ActSet<W>`] stores `W` 64-bit words. The miner is compiled for a few
//! widths and picks the smallest one that fits the log ([`width_for`]), so logs with up to 126
//! activities use two words, as fast as a single `u128`, while logs with up to
//! [`MAX_ACTIVITIES`]` − 2` activities are supported as well.

/// Maximal number of activities (including the artificial start and end activities)
pub(crate) const MAX_ACTIVITIES: usize = 1024;

/// Index of an activity
pub(crate) type Act = u16;

/// The number of 64-bit words of the smallest supported set width for `n` activities
/// (including start and end), or `None` if there are too many
pub(crate) fn width_for(n: usize) -> Option<usize> {
    [2, 4, 8, 16].into_iter().find(|w| w * 64 >= n)
}

/// A set of activities, stored as a bit mask of `W` words
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct ActSet<const W: usize>(pub(crate) [u64; W]);

impl<const W: usize> Default for ActSet<W> {
    fn default() -> Self {
        Self::EMPTY
    }
}

impl<const W: usize> std::fmt::Debug for ActSet<W> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_set().entries(self.iter()).finish()
    }
}

impl<const W: usize> ActSet<W> {
    /// The empty set
    pub(crate) const EMPTY: Self = ActSet([0; W]);

    #[inline]
    fn zip(self, other: Self, f: impl Fn(u64, u64) -> u64) -> Self {
        let mut out = self.0;
        for (o, y) in out.iter_mut().zip(other.0) {
            *o = f(*o, y);
        }
        ActSet(out)
    }

    /// The set containing only `a`
    #[inline]
    pub(crate) fn singleton(a: Act) -> Self {
        Self::EMPTY.with(a)
    }

    /// Whether `a` is in the set
    #[inline]
    pub(crate) fn contains(self, a: Act) -> bool {
        self.0[a as usize / 64] & (1 << (a % 64)) != 0
    }

    /// The set with `a` added
    #[inline]
    pub(crate) fn with(mut self, a: Act) -> Self {
        self.0[a as usize / 64] |= 1 << (a % 64);
        self
    }

    /// The set with `a` removed
    #[cfg(test)]
    #[inline]
    pub(crate) fn without(mut self, a: Act) -> Self {
        self.0[a as usize / 64] &= !(1 << (a % 64));
        self
    }

    /// Union
    #[inline]
    pub(crate) fn union(self, other: Self) -> Self {
        self.zip(other, |x, y| x | y)
    }

    /// Intersection
    #[inline]
    pub(crate) fn intersection(self, other: Self) -> Self {
        self.zip(other, |x, y| x & y)
    }

    /// Difference (`self \ other`)
    #[inline]
    pub(crate) fn difference(self, other: Self) -> Self {
        self.zip(other, |x, y| x & !y)
    }

    /// Whether every element of `self` is in `other`
    #[inline]
    pub(crate) fn is_subset(self, other: Self) -> bool {
        (0..W).all(|i| self.0[i] & !other.0[i] == 0)
    }

    /// Whether the set is empty
    #[inline]
    pub(crate) fn is_empty(self) -> bool {
        self.0.iter().all(|&w| w == 0)
    }

    /// Whether the two sets share an element
    #[inline]
    pub(crate) fn intersects(self, other: Self) -> bool {
        (0..W).any(|i| self.0[i] & other.0[i] != 0)
    }

    /// Number of elements
    #[inline]
    pub(crate) fn len(self) -> usize {
        self.0.iter().map(|w| w.count_ones() as usize).sum()
    }

    /// Elements in ascending index order
    pub(crate) fn iter(self) -> impl Iterator<Item = Act> {
        let words = self.0;
        (0..W).flat_map(move |i| {
            let mut rest = words[i];
            std::iter::from_fn(move || {
                if rest == 0 {
                    None
                } else {
                    let b = rest.trailing_zeros() as usize;
                    rest &= rest - 1;
                    Some((i * 64 + b) as Act)
                }
            })
        })
    }
}

impl<const W: usize> FromIterator<Act> for ActSet<W> {
    fn from_iter<T: IntoIterator<Item = Act>>(iter: T) -> Self {
        iter.into_iter().fold(Self::EMPTY, Self::with)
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

    /// Make the set empty over `n` variants, reusing its memory
    pub(crate) fn reset(&mut self, n: usize) {
        self.words.clear();
        self.words.resize(n.div_ceil(64), 0);
    }

    /// Add variant `i`
    #[inline]
    pub(crate) fn insert(&mut self, i: usize) {
        self.words[i / 64] |= 1u64 << (i % 64);
    }

    /// Whether variant `i` is in the set
    #[cfg(test)]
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
        let s: ActSet<2> = [1, 5, 127].into_iter().collect();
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
