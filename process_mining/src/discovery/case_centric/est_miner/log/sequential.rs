//! Sequential traces, replayed with the token game

use crate::core::event_data::case_centric::utils::{
    activity_log::ActivityLog,
    activity_projection::{END_ACTIVITY, START_ACTIVITY},
};

use super::{
    super::{
        act_set::{Act, ActSet, MAX_ACTIVITIES},
        config::EstError,
        place::Place,
    },
    EstLog, VariantReplay,
};

/// Maximal number of activities of a place for which replay merges their occurrence lists;
/// larger places scan the whole trace
const MAX_MERGE: usize = 8;

/// A log of sequential trace variants, each enclosed in the artificial start and end activities
///
/// All variants are stored in one buffer. For each variant and activity, the positions at which
/// the activity occurs are precomputed, so replaying a place only visits the events of its own
/// activities instead of the whole trace.
#[derive(Debug, Clone)]
pub(crate) struct SequenceLog<const W: usize> {
    activities: Vec<String>,
    start: Act,
    end: Act,
    /// The events of all variants, concatenated
    events: Vec<Act>,
    /// Variant `v` is `events[bounds[v]..bounds[v + 1]]`
    bounds: Vec<u32>,
    /// Positions (within its variant) of activity `a` in variant `v` are
    /// `occurrences[occ_bounds[v · |A| + a]..occ_bounds[v · |A| + a + 1]]`
    occ_bounds: Vec<u32>,
    occurrences: Vec<u32>,
    weights: Vec<u64>,
    contains: Vec<ActSet<W>>,
    trace_frequencies: Vec<u64>,
}

impl<const W: usize> SequenceLog<W> {
    /// Build from an activity projection, see [`SequenceLog::from_activity_log`]
    #[cfg(test)]
    pub(crate) fn from_projection(
        log: &crate::core::event_data::case_centric::utils::activity_projection::EventLogActivityProjection,
    ) -> Result<Self, EstError> {
        let (labels, activity_log) =
            crate::core::event_data::case_centric::utils::activity_log::from_activity_projection(
                log,
            );
        Self::from_activity_log(&labels, &activity_log)
    }

    /// Build from an [`ActivityLog`] whose activity `i` is named `labels[i]`
    ///
    /// Activities that occur in no trace are dropped. The remaining ones are indexed by name, the
    /// start and end activities come last, and variants are sorted by frequency (descending) and
    /// then by their activities, so the result does not depend on the order of the input.
    pub(crate) fn from_activity_log(
        labels: &[String],
        log: &ActivityLog,
    ) -> Result<Self, EstError> {
        if log.is_empty() {
            return Err(EstError::EmptyLog);
        }
        let mut occurring = log.activities();
        for &a in &occurring {
            let name = &labels[a];
            if name == START_ACTIVITY || name == END_ACTIVITY {
                return Err(EstError::ReservedActivityName(name.clone()));
            }
        }
        if occurring.len() + 2 > MAX_ACTIVITIES {
            return Err(EstError::TooManyActivities {
                activities: occurring.len(),
                max: MAX_ACTIVITIES - 2,
            });
        }
        occurring.sort_by(|a, b| labels[*a].cmp(&labels[*b]));
        let mut new_index: Vec<Act> = vec![0; log.alphabet_size()];
        let mut activities: Vec<String> = Vec::with_capacity(occurring.len() + 2);
        for (i, &old) in occurring.iter().enumerate() {
            new_index[old] = i as Act;
            activities.push(labels[old].clone());
        }
        let start = activities.len() as Act;
        activities.push(START_ACTIVITY.to_string());
        let end = activities.len() as Act;
        activities.push(END_ACTIVITY.to_string());

        // Variants of an `ActivityLog` are distinct, so they stay distinct after remapping
        let variants = log.variants().iter().map(|v| {
            let mut seq = Vec::with_capacity(v.activities.len() + 2);
            seq.push(start);
            seq.extend(v.activities.iter().map(|&a| new_index[a]));
            seq.push(end);
            (seq, v.count)
        });
        Ok(Self::from_variants(activities, start, end, variants))
    }

    /// Build from already indexed variants (each including start and end)
    pub(crate) fn from_variants(
        activities: Vec<String>,
        start: Act,
        end: Act,
        variants: impl IntoIterator<Item = (Vec<Act>, u64)>,
    ) -> Self {
        let mut variants: Vec<(Vec<Act>, u64)> = variants.into_iter().collect();
        variants.sort_by(|(t1, w1), (t2, w2)| w2.cmp(w1).then_with(|| t1.cmp(t2)));
        let n = activities.len();
        let total_events: usize = variants.iter().map(|(t, _)| t.len()).sum();
        let mut events = Vec::with_capacity(total_events);
        let mut bounds = Vec::with_capacity(variants.len() + 1);
        let mut occ_bounds = Vec::with_capacity(variants.len() * n + 1);
        let mut occurrences = vec![0u32; total_events];
        let mut weights = Vec::with_capacity(variants.len());
        let mut contains = Vec::with_capacity(variants.len());
        let mut trace_frequencies = vec![0u64; n];
        bounds.push(0);
        occ_bounds.push(0);
        let mut counts = vec![0u32; n];
        for (seq, w) in &variants {
            // Counting sort of the positions by activity
            counts.iter_mut().for_each(|c| *c = 0);
            for &a in seq {
                counts[a as usize] += 1;
            }
            let base = *occ_bounds.last().unwrap();
            let mut next: Vec<u32> = Vec::with_capacity(n);
            let mut offset = base;
            for &c in &counts {
                next.push(offset);
                offset += c;
                occ_bounds.push(offset);
            }
            for (i, &a) in seq.iter().enumerate() {
                occurrences[next[a as usize] as usize] = i as u32;
                next[a as usize] += 1;
            }
            let set: ActSet<W> = seq.iter().copied().collect();
            for a in set.iter() {
                trace_frequencies[a as usize] += w;
            }
            events.extend_from_slice(seq);
            bounds.push(events.len() as u32);
            weights.push(*w);
            contains.push(set);
        }
        SequenceLog {
            activities,
            start,
            end,
            events,
            bounds,
            occ_bounds,
            occurrences,
            weights,
            contains,
            trace_frequencies,
        }
    }

    /// Positions of activity `a` in variant `v`
    #[inline]
    fn positions(&self, v: usize, a: Act) -> &[u32] {
        let i = v * self.activities.len() + a as usize;
        &self.occurrences[self.occ_bounds[i] as usize..self.occ_bounds[i + 1] as usize]
    }

    /// Variant `v` as a sequence
    #[inline]
    fn variant(&self, v: usize) -> &[Act] {
        &self.events[self.bounds[v] as usize..self.bounds[v + 1] as usize]
    }
}

/// Replay `trace` on `place` with the token game
///
/// Each event first consumes a token (if its activity is in `O`), then produces one (if it is in
/// `I`), so a self-loop activity can never fire on its own token. Counts are not clamped: an
/// underfed place can still end overfed.
#[inline]
pub(crate) fn replay_sequence<const W: usize>(trace: &[Act], place: &Place<W>) -> VariantReplay {
    let mut tokens: i32 = 0;
    let mut underfed = false;
    for &a in trace {
        if place.output.contains(a) {
            tokens -= 1;
            underfed |= tokens < 0;
        }
        if place.input.contains(a) {
            tokens += 1;
        }
    }
    VariantReplay {
        underfed,
        overfed: tokens > 0,
    }
}

/// The token game on the merged occurrence lists of the place's activities
#[inline]
fn replay_merged(lists: &mut [(&[u32], bool, bool)]) -> VariantReplay {
    let mut tokens: i32 = 0;
    let mut underfed = false;
    loop {
        // The list with the earliest next position
        let mut best: Option<usize> = None;
        let mut best_pos = u32::MAX;
        for (i, (l, _, _)) in lists.iter().enumerate() {
            if let Some(&p) = l.first() {
                if p < best_pos {
                    best_pos = p;
                    best = Some(i);
                }
            }
        }
        let Some(i) = best else { break };
        let (l, consumes, produces) = &mut lists[i];
        *l = &l[1..];
        if *consumes {
            tokens -= 1;
            underfed |= tokens < 0;
        }
        if *produces {
            tokens += 1;
        }
    }
    VariantReplay {
        underfed,
        overfed: tokens > 0,
    }
}

impl<const W: usize> EstLog<W> for SequenceLog<W> {
    fn activities(&self) -> &[String] {
        &self.activities
    }
    fn start(&self) -> Act {
        self.start
    }
    fn end(&self) -> Act {
        self.end
    }
    fn weights(&self) -> &[u64] {
        &self.weights
    }
    fn contains(&self) -> &[ActSet<W>] {
        &self.contains
    }
    fn trace_frequencies(&self) -> &[u64] {
        &self.trace_frequencies
    }
    fn replay(&self, variant: usize, place: &Place<W>) -> VariantReplay {
        let acts = place.activities().intersection(self.contains[variant]);
        let trace = self.variant(variant);
        if acts.len() > MAX_MERGE {
            return replay_sequence(trace, place);
        }
        let mut lists: [(&[u32], bool, bool); MAX_MERGE] = [(&[], false, false); MAX_MERGE];
        let mut k = 0;
        let mut touched = 0;
        for a in acts.iter() {
            let l = self.positions(variant, a);
            touched += l.len();
            lists[k] = (l, place.output.contains(a), place.input.contains(a));
            k += 1;
        }
        // Merging costs about |acts| per touched event; scanning one test per event
        if touched * k > trace.len() * 2 {
            return replay_sequence(trace, place);
        }
        replay_merged(&mut lists[..k])
    }
    fn occurrences(&self, variant: usize, a: Act) -> Option<&[u32]> {
        Some(self.positions(variant, a))
    }
    fn eventually_follows(&self, variant: usize) -> Vec<(Act, ActSet<W>)> {
        let mut seen = ActSet::EMPTY;
        let mut before: Vec<ActSet<W>> = vec![ActSet::EMPTY; self.activities.len()];
        for &b in self.variant(variant) {
            before[b as usize] = before[b as usize].union(seen);
            seen = seen.with(b);
        }
        self.contains[variant]
            .iter()
            .map(|b| (b, before[b as usize]))
            .collect()
    }
    fn first_occurrences(&self, variant: usize) -> Vec<(Act, f64)> {
        self.contains[variant]
            .iter()
            .map(|a| (a, (self.positions(variant, a)[0] + 1) as f64))
            .collect()
    }
    fn is_sequential(&self) -> bool {
        true
    }
    fn sequence(&self, variant: usize) -> Option<&[Act]> {
        Some(self.variant(variant))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn place(i: &[Act], o: &[Act]) -> Place<2> {
        Place::new(i.iter().copied().collect(), o.iter().copied().collect())
    }

    #[test]
    fn token_game_matches_definition() {
        // ▶=0, a=1, b=2, ■=3
        let t = [0, 1, 2, 3];
        assert!(replay_sequence(&t, &place(&[0], &[1])).fitting());
        // (b|a): a consumes before b produces -> underfed; one token in, one out -> not overfed
        let r = replay_sequence(&t, &place(&[2], &[1]));
        assert!(r.underfed && !r.overfed);
        // (a|■) with two a's: overfed only
        let r = replay_sequence(&[0, 1, 1, 3], &place(&[1], &[3]));
        assert!(!r.underfed && r.overfed);
        // self-loop place (a|a) is underfed: a consumes before it produces
        let r = replay_sequence(&t, &place(&[1], &[1]));
        assert!(r.underfed && !r.overfed);
        // (▶,a|a,■) with self-loop on a fits
        assert!(replay_sequence(&[0, 1, 1, 3], &place(&[0, 1], &[1, 3])).fitting());
    }

    #[test]
    fn merged_replay_equals_full_replay() {
        // Long traces over 12 activities, so both replay paths are taken
        let mut seed = 0x1234_5678_9ABC_DEF1u64;
        let mut next = |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % n
        };
        let names: Vec<String> = (0..14).map(|i| format!("a{i}")).collect();
        let (start, end) = (12, 13);
        let variants: Vec<(Vec<Act>, u64)> = (0..30)
            .map(|_| {
                let len = next(60) as usize;
                let mut t = vec![start];
                t.extend((0..len).map(|_| next(12) as Act));
                t.push(end);
                (t, 1 + next(3))
            })
            .collect();
        let log = SequenceLog::from_variants(names, start, end, variants);
        for _ in 0..3000 {
            let set = |next: &mut dyn FnMut(u64) -> u64| -> ActSet<2> {
                (0..1 + next(4)).map(|_| next(14) as Act).collect()
            };
            let p = Place::new(set(&mut next), set(&mut next));
            for v in 0..log.num_variants() {
                assert_eq!(
                    log.replay(v, &p),
                    replay_sequence(log.variant(v), &p),
                    "{p:?} on variant {v}"
                );
            }
        }
        // Occurrence positions are complete
        for v in 0..log.num_variants() {
            let total: usize = (0..14).map(|a| log.positions(v, a).len()).sum();
            assert_eq!(total, log.variant(v).len());
        }
    }
}
