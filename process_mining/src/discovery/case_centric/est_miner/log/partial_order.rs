//! Labeled partial orders, replayed with the Firing LPO approach (eST² Miner)

use std::collections::HashMap;

use crate::core::event_data::case_centric::utils::{
    activity_projection::{END_ACTIVITY, START_ACTIVITY},
    partial_orders::{Lpo, PartialOrderActivityProjection},
};

use super::{
    super::{
        act_set::{Act, ActSet, MAX_ACTIVITIES},
        config::EstError,
        firing_lpo::{fire_place, LpoVariant},
        place::Place,
    },
    EstLog, VariantReplay,
};

/// Turn `lpo` into a variant with a unique start node (below all nodes) and end node (above
/// all nodes), mapping its labels with `map`
pub(crate) fn variant_from_lpo(
    lpo: &Lpo,
    map: impl Fn(usize) -> Act,
    start: Act,
    end: Act,
) -> LpoVariant {
    let n = lpo.len() + 2;
    let words = n.div_ceil(64);
    let mut labels = Vec::with_capacity(n);
    labels.push(start);
    labels.extend(lpo.labels().iter().map(|&l| map(l)));
    labels.push(end);
    let mut below = vec![vec![0u64; words]; n];
    for (v, b) in below.iter_mut().enumerate().take(n - 1).skip(1) {
        b[0] |= 1;
        for u in 0..lpo.len() {
            if lpo.is_below(u, v - 1) {
                b[(u + 1) / 64] |= 1 << ((u + 1) % 64);
            }
        }
    }
    for u in 0..n - 1 {
        below[n - 1][u / 64] |= 1 << (u % 64);
    }
    LpoVariant {
        labels,
        below,
        chain: lpo.is_chain(),
    }
}

/// A log of labeled partial orders, each enclosed in the artificial start and end activities
#[derive(Debug, Clone)]
pub(crate) struct LpoLog {
    activities: Vec<String>,
    start: Act,
    end: Act,
    variants: Vec<LpoVariant>,
    weights: Vec<u64>,
    contains: Vec<ActSet>,
    heights: Vec<Vec<usize>>,
}

impl LpoLog {
    /// Build from a partial order projection
    ///
    /// Activities are indexed by name, followed by the start and end activities, and variants
    /// are sorted by frequency (descending), then by their labels, like [`SequenceLog`]. A log
    /// of totally ordered traces is therefore indexed exactly like the sequential log.
    ///
    /// [`SequenceLog`]: super::SequenceLog
    pub(crate) fn from_projection(log: &PartialOrderActivityProjection) -> Result<Self, EstError> {
        let traces: Vec<&(Lpo, u64)> = log.variants.iter().filter(|(_, w)| *w > 0).collect();
        if traces.is_empty() {
            return Err(EstError::EmptyLog);
        }
        let mut occurring: Vec<usize> = traces
            .iter()
            .flat_map(|(l, _)| l.labels().iter().copied())
            .collect();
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

        let mut variants: Vec<(LpoVariant, u64)> = traces
            .iter()
            .map(|(l, w)| (variant_from_lpo(l, |a| new_index[&a], start, end), *w))
            .collect();
        variants.sort_by(|(v1, w1), (v2, w2)| {
            w2.cmp(w1)
                .then_with(|| v1.labels.cmp(&v2.labels))
                .then_with(|| v1.below.cmp(&v2.below))
        });
        let contains = variants
            .iter()
            .map(|(v, _)| v.labels.iter().copied().collect())
            .collect();
        let heights = variants
            .iter()
            .map(|(v, _)| {
                // Longest chain from the start node; nodes are in topological order
                let mut h = vec![0usize; v.labels.len()];
                for x in 1..v.labels.len() {
                    h[x] = (0..x)
                        .filter(|&u| v.is_below(u, x))
                        .map(|u| h[u] + 1)
                        .max()
                        .unwrap_or(0);
                }
                h
            })
            .collect();
        let (variants, weights) = variants.into_iter().unzip();
        Ok(LpoLog {
            activities,
            start,
            end,
            variants,
            weights,
            contains,
            heights,
        })
    }
}

impl EstLog for LpoLog {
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
        fire_place(&self.variants[variant], place)
    }
    fn first_occurrences(&self, variant: usize) -> Vec<(Act, f64)> {
        let v = &self.variants[variant];
        let mut first: HashMap<Act, usize> = HashMap::new();
        for (x, &a) in v.labels.iter().enumerate() {
            let h = self.heights[variant][x];
            first.entry(a).and_modify(|m| *m = (*m).min(h)).or_insert(h);
        }
        let mut out: Vec<(Act, f64)> = first
            .into_iter()
            .map(|(a, h)| (a, (h + 1) as f64))
            .collect();
        out.sort_by_key(|(a, _)| *a);
        out
    }
}
