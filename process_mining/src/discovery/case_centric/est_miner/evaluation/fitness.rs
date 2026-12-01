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

use super::super::{act_set::VariantSet, log::EstLog, place::Place};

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
    pub(crate) overfed: bool,
    /// Combined fitness value
    pub(crate) fitness: f64,
    /// The variants the place can replay (including those it is not connected to); only kept
    /// for fitting places
    pub(crate) fitting_variants: Option<VariantSet>,
    /// Number of traces the place can replay
    pub(crate) fitting_traces: u64,
}

/// Counts for one group of traces (activated by a set of activities)
#[derive(Default, Clone, Copy)]
struct Counts {
    total: u64,
    fitting: u64,
    underfed: u64,
    overfed: u64,
}

impl Counts {
    fn add(&mut self, w: u64, underfed: bool, overfed: bool) {
        self.total += w;
        if underfed {
            self.underfed += w;
        }
        if overfed {
            self.overfed += w;
        }
        if !underfed && !overfed {
            self.fitting += w;
        }
    }
}

/// Evaluate `place` on all variants of `log` with threshold `tau`
pub(crate) fn evaluate_place<L: EstLog + ?Sized>(
    log: &L,
    place: &Place,
    tau: f64,
) -> PlaceEvaluation {
    let acts = place.activities();
    let act_list: Vec<u8> = acts.iter().collect();
    let mut rel = Counts::default();
    let mut per_act = vec![Counts::default(); act_list.len()];
    let n = log.num_variants();
    let mut fitting_variants = VariantSet::new(n);
    let mut fitting_traces = 0;
    for (v, (&w, &contains)) in log.weights().iter().zip(log.contains()).enumerate() {
        if !contains.intersects(acts) {
            // Not connected to the place: trivially replayable
            fitting_variants.insert(v);
            fitting_traces += w;
            continue;
        }
        let r = log.replay(v, place);
        rel.add(w, r.underfed, r.overfed);
        for (i, &a) in act_list.iter().enumerate() {
            if contains.contains(a) {
                per_act[i].add(w, r.underfed, r.overfed);
            }
        }
        if r.fitting() {
            fitting_variants.insert(v);
            fitting_traces += w;
        }
    }
    let ratio = |c: &Counts| {
        if c.total == 0 {
            1.0
        } else {
            c.fitting as f64 / c.total as f64
        }
    };
    let groups = std::iter::once(&rel).chain(per_act.iter());
    let mut fitting = true;
    let mut underfed = false;
    let mut overfed = false;
    let mut fitness: f64 = 1.0;
    for c in groups {
        if c.total == 0 {
            continue;
        }
        fitting &= frac_ge(c.fitting, c.total, tau);
        underfed |= frac_gt(c.underfed, c.total, 1.0 - tau);
        overfed |= frac_gt(c.overfed, c.total, 1.0 - tau);
        fitness = fitness.min(ratio(c));
    }
    PlaceEvaluation {
        fitting,
        underfed,
        overfed,
        fitness,
        fitting_variants: fitting.then_some(fitting_variants),
        fitting_traces,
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
    pub(crate) fn seq_log(acts: &[&str], variants: &[(&str, u64)]) -> SequenceLog {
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

    fn set(log: &SequenceLog, names: &[&str]) -> ActSet {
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
