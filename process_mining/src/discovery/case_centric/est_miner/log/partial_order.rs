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
/// all nodes), mapping its labels with `map`; nodes `map` returns `None` for are dropped (the
/// order restricted to the remaining nodes is still a partial order)
pub(crate) fn variant_from_lpo(
    lpo: &Lpo,
    map: impl Fn(usize) -> Option<Act>,
    start: Act,
    end: Act,
) -> LpoVariant {
    let kept: Vec<(usize, Act)> = (0..lpo.len())
        .filter_map(|u| map(lpo.label(u)).map(|a| (u, a)))
        .collect();
    let n = kept.len() + 2;
    let words = n.div_ceil(64);
    let mut labels = Vec::with_capacity(n);
    labels.push(start);
    labels.extend(kept.iter().map(|&(_, a)| a));
    labels.push(end);
    // Row `v` (`words` words) holds the strict predecessors of node `v`
    let mut below = vec![0u64; n * words];
    let mut set = |v: usize, u: usize| below[v * words + u / 64] |= 1 << (u % 64);
    for (k, &(v, _)) in kept.iter().enumerate() {
        set(k + 1, 0);
        for (j, &(u, _)) in kept[..k].iter().enumerate() {
            if lpo.is_below(u, v) {
                set(k + 1, j + 1);
            }
        }
    }
    for u in 0..n - 1 {
        set(n - 1, u);
    }
    // Kept nodes are in topological order, so the order is total iff consecutive ones are ordered
    let chain = kept.windows(2).all(|p| lpo.is_below(p[0].0, p[1].0));
    LpoVariant {
        labels,
        below,
        words,
        chain,
    }
}

/// A log of labeled partial orders, each enclosed in the artificial start and end activities
#[derive(Debug, Clone)]
pub(crate) struct LpoLog<const W: usize> {
    activities: Vec<String>,
    start: Act,
    end: Act,
    variants: Vec<LpoVariant>,
    weights: Vec<u64>,
    contains: Vec<ActSet<W>>,
    heights: Vec<Vec<usize>>,
    trace_frequencies: Vec<u64>,
}

impl<const W: usize> LpoLog<W> {
    /// Build from a partial order projection
    ///
    /// Activities are indexed by name, followed by the start and end activities, and variants
    /// are sorted by frequency (descending), then by their labels, like [`SequenceLog`]. A log
    /// of totally ordered traces is therefore indexed exactly like the sequential log.
    ///
    /// Activities with `keep[a] == false` are removed from the partial orders.
    ///
    /// [`SequenceLog`]: super::SequenceLog
    pub(crate) fn from_projection(
        log: &PartialOrderActivityProjection,
        keep: &[bool],
    ) -> Result<Self, EstError> {
        let traces: Vec<&(Lpo, u64)> = log.variants.iter().filter(|(_, w)| *w > 0).collect();
        if traces.is_empty() {
            return Err(EstError::EmptyLog);
        }
        let mut occurring: Vec<usize> = traces
            .iter()
            .flat_map(|(l, _)| l.labels().iter().copied())
            .filter(|&a| keep[a])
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
            .map(|(l, w)| {
                (
                    variant_from_lpo(l, |a| new_index.get(&a).copied(), start, end),
                    *w,
                )
            })
            .collect();
        variants.sort_by(|(v1, w1), (v2, w2)| {
            w2.cmp(w1)
                .then_with(|| v1.labels.cmp(&v2.labels))
                .then_with(|| v1.below.cmp(&v2.below))
        });
        let contains: Vec<ActSet<W>> = variants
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
        let mut trace_frequencies = vec![0u64; activities.len()];
        for ((_, w), set) in variants.iter().zip(&contains) {
            for a in ActSet::iter(*set) {
                trace_frequencies[a as usize] += w;
            }
        }
        let (variants, weights) = variants.into_iter().unzip();
        Ok(LpoLog {
            activities,
            start,
            end,
            variants,
            weights,
            contains,
            heights,
            trace_frequencies,
        })
    }
}

impl<const W: usize> EstLog<W> for LpoLog<W> {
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
    fn trace_frequencies(&self) -> &[u64] {
        &self.trace_frequencies
    }
    fn contains(&self) -> &[ActSet<W>] {
        &self.contains
    }
    fn replay(&self, variant: usize, place: &Place<W>) -> VariantReplay {
        fire_place(&self.variants[variant], place)
    }
    fn eventually_follows(&self, variant: usize) -> Vec<(Act, ActSet<W>)> {
        let v = &self.variants[variant];
        let mut before: Vec<ActSet<W>> = vec![ActSet::EMPTY; self.activities.len()];
        for x in 0..v.labels.len() {
            let b = v.labels[x] as usize;
            for u in 0..x {
                if v.is_below(u, x) {
                    before[b] = before[b].with(v.labels[u]);
                }
            }
        }
        self.contains[variant]
            .iter()
            .map(|b| (b, before[b as usize]))
            .collect()
    }
    fn directly_follows(&self, variant: usize) -> Vec<(Act, Act)> {
        // The covering relation: x directly above u, with no node in between (nodes are in
        // topological order)
        let v = &self.variants[variant];
        let n = v.labels.len();
        let mut pairs = Vec::new();
        for x in 0..n {
            for u in 0..x {
                if v.is_below(u, x) && !(u + 1..x).any(|w| v.is_below(u, w) && v.is_below(w, x)) {
                    pairs.push((v.labels[u], v.labels[x]));
                }
            }
        }
        pairs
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
