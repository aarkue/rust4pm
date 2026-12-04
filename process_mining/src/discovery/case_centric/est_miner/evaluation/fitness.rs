//! Combined fitness of a single place (Mannel & van der Aalst, 2024, Def. 3.5, 5.1, 5.5)
//!
//! For a place `p = (I|O)` and threshold `τ`:
//! - relative fitness: fitting traces among those containing an activity of `I ∪ O`,
//! - aggregated fitness: the minimum, over `a ∈ I ∪ O`, of fitting traces among those
//!   containing `a`,
//! - combined fitness: the minimum of both. `p` is fitting iff it is at least `τ`.
//!
//! `p` is underfed (overfed) iff, for relative or aggregated fitness, more than `1 − τ` of the
//! respective traces are underfed (overfed). Both are monotone in the candidate tree (Lemma 5.3),
//! which the traversal uses to skip subtrees.
//!
//! The size of every group of traces is known before replaying (the traces containing an
//! activity of the place, or a given activity), so evaluation can stop as soon as the place
//! cannot be fitting anymore and the statuses needed for pruning are known.

use super::super::{
    act_set::Act,
    log::{EstLog, VariantReplay},
    place::Place,
};

/// Places with at most this many activities keep their per-activity counters on the stack
const SMALL: usize = 32;

/// Tolerance of threshold comparisons, so that, e.g., `4/5 ≥ 0.8` holds
const EPS: f64 = 1e-9;

/// `num / den ≥ t`, with tolerance
#[inline]
pub(crate) fn frac_ge(num: u64, den: u64, t: f64) -> bool {
    num as f64 >= (t - EPS) * den as f64
}

/// `num / den > t`, with tolerance
#[inline]
pub(crate) fn frac_gt(num: u64, den: u64, t: f64) -> bool {
    num as f64 > (t + EPS) * den as f64
}

/// The fitness status of one place with respect to the log and `τ`
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PlaceEvaluation {
    /// Combined fitness is at least `τ`
    pub(crate) fitting: bool,
    /// Underfed with respect to relative or aggregated fitness
    pub(crate) underfed: bool,
    /// Overfed with respect to relative or aggregated fitness
    ///
    /// If the evaluation stopped early, `false` may also mean unknown; this only costs pruning.
    pub(crate) overfed: bool,
    /// Combined fitness value (an upper bound if the evaluation stopped early, which only
    /// happens for unfitting places)
    pub(crate) fitness: f64,
    /// The variants the place cannot replay, ascending; only kept for fitting places
    pub(crate) unfitting_variants: Vec<u32>,
    /// Variants replayed
    pub(crate) replayed: u32,
    /// Number of traces the place can replay (complete for fitting places)
    pub(crate) fitting_traces: u64,
}

/// Unfitting traces of one group (traces activated by a set of activities)
#[derive(Default, Clone, Copy)]
struct Counts {
    unfitting: u64,
    underfed: u64,
    overfed: u64,
}

impl Counts {
    #[inline]
    fn add(&mut self, w: u64, underfed: bool, overfed: bool) {
        self.unfitting += w;
        if underfed {
            self.underfed += w;
        }
        if overfed {
            self.overfed += w;
        }
    }
}

/// Evaluate `place` on all variants of `log` with threshold `tau`
///
/// Stops early once the place cannot be fitting and the statuses the candidate tree needs are
/// known: underfed, and overfed if the place has preset children (`|O| = 1`).
pub(crate) fn evaluate_place<const W: usize, L: EstLog<W> + ?Sized>(
    log: &L,
    place: &Place<W>,
    tau: f64,
) -> PlaceEvaluation {
    evaluate(log, place, tau, true, |v| log.replay(v, place))
}

/// Like [`evaluate_place`], but replaying variant `v` with `replay(v)`, which must agree with
/// [`EstLog::replay`]; it is called with ascending variants
pub(crate) fn evaluate_place_with<const W: usize, L: EstLog<W> + ?Sized>(
    log: &L,
    place: &Place<W>,
    tau: f64,
    replay: impl FnMut(usize) -> VariantReplay,
) -> PlaceEvaluation {
    evaluate(log, place, tau, true, replay)
}

/// Like [`evaluate_place`], but always replays all variants
#[cfg(test)]
pub(crate) fn evaluate_place_exact<const W: usize, L: EstLog<W> + ?Sized>(
    log: &L,
    place: &Place<W>,
    tau: f64,
) -> PlaceEvaluation {
    evaluate(log, place, tau, false, |v| log.replay(v, place))
}

fn evaluate<const W: usize, L: EstLog<W> + ?Sized>(
    log: &L,
    place: &Place<W>,
    tau: f64,
    early_exit: bool,
    mut replay: impl FnMut(usize) -> VariantReplay,
) -> PlaceEvaluation {
    let acts = place.activities();
    let freq = log.trace_frequencies();
    // Places are small; larger ones (only without a depth limit) use the heap
    let mut act_stack: [Act; SMALL] = [0; SMALL];
    let act_heap: Vec<Act>;
    let act_list: &[Act] = if acts.len() <= SMALL {
        let mut k = 0;
        for a in acts.iter() {
            act_stack[k] = a;
            k += 1;
        }
        &act_stack[..k]
    } else {
        act_heap = acts.iter().collect();
        &act_heap
    };
    let k = act_list.len();
    // Group sizes are known up front
    let weights = log.weights();
    let contains = log.contains();
    let rel_total: u64 = weights
        .iter()
        .zip(contains)
        .filter(|(_, c)| c.intersects(acts))
        .map(|(w, _)| *w)
        .sum();
    let totals = || std::iter::once(rel_total).chain(act_list.iter().map(|&a| freq[a as usize]));

    let mut rel = Counts::default();
    let mut per_act_stack = [Counts::default(); SMALL];
    let mut per_act_heap: Vec<Counts>;
    let per_act: &mut [Counts] = if k <= SMALL {
        &mut per_act_stack[..k]
    } else {
        per_act_heap = vec![Counts::default(); k];
        &mut per_act_heap
    };
    let mut unfitting_variants: Vec<u32> = Vec::new();
    let mut replayed = 0u32;
    let mut fitting_traces = 0;
    let need_overfed = place.output.len() == 1;
    let mut stopped = false;
    for (v, (&w, &c)) in weights.iter().zip(contains).enumerate() {
        if !c.intersects(acts) {
            // Not connected to the place: trivially replayable
            fitting_traces += w;
            continue;
        }
        replayed += 1;
        let r = replay(v);
        if r.fitting() {
            fitting_traces += w;
            continue;
        }
        unfitting_variants.push(v as u32);
        rel.add(w, r.underfed, r.overfed);
        for (i, &a) in act_list.iter().enumerate() {
            if c.contains(a) {
                per_act[i].add(w, r.underfed, r.overfed);
            }
        }
        if early_exit {
            let groups = || std::iter::once(&rel).chain(per_act.iter()).zip(totals());
            let impossible = groups().any(|(g, total)| !frac_ge(total - g.unfitting, total, tau));
            if impossible {
                let underfed = groups().any(|(g, t)| frac_gt(g.underfed, t, 1.0 - tau));
                let overfed = groups().any(|(g, t)| frac_gt(g.overfed, t, 1.0 - tau));
                if underfed && (overfed || !need_overfed) {
                    stopped = true;
                    break;
                }
            }
        }
    }
    let mut fitting = !stopped;
    let mut underfed = false;
    let mut overfed = false;
    let mut fitness: f64 = 1.0;
    for (g, total) in std::iter::once(&rel).chain(per_act.iter()).zip(totals()) {
        if total == 0 {
            continue;
        }
        fitting &= frac_ge(total - g.unfitting, total, tau);
        underfed |= frac_gt(g.underfed, total, 1.0 - tau);
        overfed |= frac_gt(g.overfed, total, 1.0 - tau);
        fitness = fitness.min((total - g.unfitting) as f64 / total as f64);
    }
    if !fitting {
        unfitting_variants = Vec::new();
    }
    PlaceEvaluation {
        fitting,
        underfed,
        overfed,
        fitness,
        unfitting_variants,
        fitting_traces,
        replayed,
    }
}

#[cfg(test)]
pub(crate) use tests::seq_log;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::discovery::case_centric::est_miner::{
        act_set::{Act, ActSet},
        log::SequenceLog,
    };

    /// Log over named activities; variants are given as names separated by spaces, without
    /// start and end
    pub(crate) fn seq_log(acts: &[&str], variants: &[(&str, u64)]) -> SequenceLog<2> {
        let mut activities: Vec<String> = acts.iter().map(|s| s.to_string()).collect();
        let start = activities.len() as Act;
        activities.push("__START".into());
        let end = activities.len() as Act;
        activities.push("__END".into());
        let idx = |n: &str| activities.iter().position(|a| a == n).unwrap() as Act;
        let vs: Vec<(Vec<Act>, u64)> = variants
            .iter()
            .map(|(t, w)| {
                let mut seq = vec![start];
                seq.extend(t.split_whitespace().map(idx));
                seq.push(end);
                (seq, *w)
            })
            .collect();
        SequenceLog::from_variants(activities.clone(), start, end, vs)
    }

    fn set(log: &SequenceLog<2>, names: &[&str]) -> ActSet<2> {
        names
            .iter()
            .map(|n| log.activities().iter().position(|a| a == n).unwrap() as Act)
            .collect()
    }

    #[test]
    fn delta_paper_fig_11_aggregated_below_relative() {
        // L1 = [<a,b>^90, <x,y>^20, <c>^10], p = (a|b,c): agg = min(90/90, 90/90, 0/10) = 0,
        // rel = 90/100
        let log = seq_log(
            &["a", "b", "c", "x", "y"],
            &[("a b", 90), ("x y", 20), ("c", 10)],
        );
        let p = Place::new(set(&log, &["a"]), set(&log, &["b", "c"]));
        let e = evaluate_place(&log, &p, 0.5);
        assert_eq!(e.fitness, 0.0);
        assert!(!e.fitting);
        assert!(e.underfed);
        let e = evaluate_place(&log, &p, 0.0);
        assert!(e.fitting);
    }

    #[test]
    fn delta_paper_fig_11_aggregated_above_relative() {
        // L2 = [<a,b,a,c>^33, <x>^1, <b>^33, <c>^33]: agg = min(33/33, 33/66, 33/66) = 1/2,
        // rel = 33/99
        let log = seq_log(
            &["a", "b", "c", "x"],
            &[("a b a c", 33), ("x", 1), ("b", 33), ("c", 33)],
        );
        let p = Place::new(set(&log, &["a"]), set(&log, &["b", "c"]));
        let e = evaluate_place(&log, &p, 0.3);
        assert!((e.fitness - 1.0 / 3.0).abs() < 1e-12);
        assert!(e.fitting);
        assert!(!evaluate_place(&log, &p, 0.34).fitting);
    }

    #[test]
    fn specpp_worked_example() {
        // L = [<▶,a,b,■>^4, <▶,a,a,■>^6], p = (▶|a), τ = 0.5: fit 0.4, underfed 0.6
        let log = seq_log(&["a", "b"], &[("a b", 4), ("a a", 6)]);
        let p = Place::new(set(&log, &["__START"]), set(&log, &["a"]));
        let e = evaluate_place(&log, &p, 0.5);
        assert!((e.fitness - 0.4).abs() < 1e-12);
        assert!(!e.fitting && e.underfed && !e.overfed);
        assert_eq!(e.fitting_traces, 4);
    }

    #[test]
    fn exact_threshold_boundaries() {
        // 4 of 5 traces fit (a|b): fitness 0.8 must count as fitting for τ = 0.8
        let log = seq_log(&["a", "b"], &[("a b", 4), ("b a", 1)]);
        let p = Place::new(set(&log, &["a"]), set(&log, &["b"]));
        let e = evaluate_place(&log, &p, 0.8);
        assert!(e.fitting);
        // underfed fraction 0.2 is not more than 1 - 0.8
        assert!(!e.underfed);
        assert!(evaluate_place(&log, &p, 0.81).underfed);
    }
}
