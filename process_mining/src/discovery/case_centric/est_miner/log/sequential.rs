//! Sequential traces, replayed with the token game

use std::collections::HashMap;

use crate::core::event_data::case_centric::utils::activity_projection::{
    EventLogActivityProjection, END_ACTIVITY, START_ACTIVITY,
};

use super::{
    super::{
        act_set::{Act, ActSet, MAX_ACTIVITIES},
        config::EstError,
        place::Place,
    },
    EstLog, VariantReplay,
};

/// A log of sequential trace variants, each enclosed in the artificial start and end activities
#[derive(Debug, Clone)]
pub(crate) struct SequenceLog {
    activities: Vec<String>,
    start: Act,
    end: Act,
    variants: Vec<Vec<Act>>,
    weights: Vec<u64>,
    contains: Vec<ActSet>,
}

impl SequenceLog {
    /// Build from an activity projection
    ///
    /// Activities that occur in no trace are dropped. The remaining ones are indexed by name, the
    /// start and end activities come last, and variants are sorted by frequency (descending) and
    /// then by their activities, so the result does not depend on the order of `log`.
    pub(crate) fn from_projection(log: &EventLogActivityProjection) -> Result<Self, EstError> {
        let traces: Vec<&(Vec<usize>, u64)> = log.traces.iter().filter(|(_, w)| *w > 0).collect();
        if traces.is_empty() {
            return Err(EstError::EmptyLog);
        }
        let mut occurring: Vec<usize> =
            traces.iter().flat_map(|(t, _)| t.iter().copied()).collect();
        occurring.sort_unstable();
        occurring.dedup();
        for &a in &occurring {
            let name = &log.activities[a];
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
        occurring.sort_by(|a, b| log.activities[*a].cmp(&log.activities[*b]));
        let mut new_index: HashMap<usize, Act> = HashMap::new();
        let mut activities: Vec<String> = Vec::with_capacity(occurring.len() + 2);
        for (i, &old) in occurring.iter().enumerate() {
            new_index.insert(old, i as Act);
            activities.push(log.activities[old].clone());
        }
        let start = activities.len() as Act;
        activities.push(START_ACTIVITY.to_string());
        let end = activities.len() as Act;
        activities.push(END_ACTIVITY.to_string());

        let mut merged: HashMap<Vec<Act>, u64> = HashMap::new();
        for (trace, w) in traces {
            let mut seq = Vec::with_capacity(trace.len() + 2);
            seq.push(start);
            seq.extend(trace.iter().map(|a| new_index[a]));
            seq.push(end);
            *merged.entry(seq).or_insert(0) += w;
        }
        Ok(Self::from_variants(activities, start, end, merged))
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
        let contains = variants
            .iter()
            .map(|(t, _)| t.iter().copied().collect())
            .collect();
        let (variants, weights) = variants.into_iter().unzip();
        SequenceLog {
            activities,
            start,
            end,
            variants,
            weights,
            contains,
        }
    }
}

/// Replay `trace` on `place` with the token game
///
/// Each event first consumes a token (if its activity is in `O`), then produces one (if it is in
/// `I`), so a self-loop activity can never fire on its own token. Counts are not clamped: an
/// underfed place can still end overfed.
#[inline]
pub(crate) fn replay_sequence(trace: &[Act], place: &Place) -> VariantReplay {
    let (input, output) = (place.input.0, place.output.0);
    let mut tokens: i32 = 0;
    let mut underfed = false;
    for &a in trace {
        let bit = 1u128 << a;
        if output & bit != 0 {
            tokens -= 1;
            underfed |= tokens < 0;
        }
        if input & bit != 0 {
            tokens += 1;
        }
    }
    VariantReplay {
        underfed,
        overfed: tokens > 0,
    }
}

impl EstLog for SequenceLog {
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
    fn contains(&self) -> &[ActSet] {
        &self.contains
    }
    fn replay(&self, variant: usize, place: &Place) -> VariantReplay {
        replay_sequence(&self.variants[variant], place)
    }
    fn first_occurrences(&self, variant: usize) -> Vec<(Act, f64)> {
        let mut seen = ActSet::EMPTY;
        let mut out = Vec::new();
        for (i, &a) in self.variants[variant].iter().enumerate() {
            if !seen.contains(a) {
                seen = seen.with(a);
                out.push((a, (i + 1) as f64));
            }
        }
        out
    }
    fn sequences(&self) -> Option<&[Vec<Act>]> {
        Some(&self.variants)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn place(i: &[Act], o: &[Act]) -> Place {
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
}
