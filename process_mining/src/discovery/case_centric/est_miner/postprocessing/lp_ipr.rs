//! Final removal of implicit places by linear programming (feature `est-lp`)
//!
//! The pairwise criterion of [`implicit`](super::super::implicit) only finds places implied by
//! two others with matching net effects. Here, places implied by any non-negative combination of
//! the other places are found with the linear program of Garcia-Valles & Colom ("Implicit places
//! in net systems", 1999; see also Silva, Teruel & Colom, "Linear algebraic and linear
//! programming techniques for the analysis of place/transition net systems", 1998): with `C`
//! the incidence and `Pre` the pre-incidence matrix, a place `p` is implicit for the initial
//! marking `m₀` if `m₀(p) ≥ max(0, z)` for
//!
//! ```text
//! z = min  y · m₀ + μ
//!     s.t. y · C ≤ C_p
//!          y · Pre_t + μ ≥ Pre(p, t)   for every t ∈ p•
//!          y ≥ 0, y(p) = 0
//! ```
//!
//! As in `SPECpp`, `y` and `μ` are real (the LP relaxation of the integer program, which finds
//! at least as many implicit places and is just as sound). Then `p` never disables a transition
//! the other places enable, so removing it does not change the firing sequences.
//!
//! A trace only fits an eST net if it ends in the final marking, with all places but the sink
//! empty. The program above ignores final markings (it is about prefix-closed languages), so `p`
//! could still keep tokens at the end, and removing it could make more traces fit. So `p` is
//! only removed if it is also implicit in the reverse net (arcs reversed) for the final marking
//! `m_f`: a firing sequence of the net without `p` that ends in `m_f` is, reversed, a firing
//! sequence of the reverse net without `p` from `m_f`, which `p` does not restrict there; so `p`
//! is empty at its end, and the traces that fit stay the same.
//!
//! The source place (marked initially, enabling ▶) and the sink place (filled by ■) take part as
//! other places. Places are checked one at a time against the remaining ones, from the most
//! complex to the simplest one. Removing places only makes the others less implicit, so all
//! places are first checked against the whole model in parallel, and only the ones found
//! implicit are checked again in order.

use microlp::{ComparisonOp, Error, OptimizationDirection, Problem};
use rayon::prelude::*;

use super::{
    super::{
        act_set::{Act, ActSet},
        place::Place,
    },
    Model, PostContext, PostProcessor,
};

/// A row of the net: a place of the model, or the source or sink place
#[derive(Debug, Clone, Copy)]
struct Row<const W: usize> {
    /// Activities producing into it
    post: ActSet<W>,
    /// Activities consuming from it
    pre: ActSet<W>,
    /// Initial marking
    m0: f64,
    /// Final marking
    mf: f64,
}

impl<const W: usize> Row<W> {
    fn of(p: &Place<W>) -> Self {
        Row {
            post: p.input,
            pre: p.output,
            m0: 0.0,
            mf: 0.0,
        }
    }

    /// The row in the reverse net, whose initial marking is the final one
    fn reversed(&self) -> Self {
        Row {
            post: self.pre,
            pre: self.post,
            m0: self.mf,
            mf: self.m0,
        }
    }

    /// Effect of activity `t` on the tokens
    fn c(&self, t: Act) -> f64 {
        f64::from(i8::from(self.post.contains(t)) - i8::from(self.pre.contains(t)))
    }

    fn pre(&self, t: Act) -> f64 {
        f64::from(u8::from(self.pre.contains(t)))
    }
}

/// Whether `p` is implicit with respect to `others` for its initial marking, by the program of
/// Garcia-Valles & Colom (activities `acts`)
fn implicit_for_m0<const W: usize>(p: &Row<W>, others: &[Row<W>], acts: ActSet<W>) -> bool {
    // A transition that only `p` restricts is disabled without `p` (as soon as it would be
    // without p), so `p` is not implicit; this skips most programs
    if p.pre
        .iter()
        .any(|t| !others.iter().any(|q| q.pre.contains(t)))
    {
        return false;
    }
    let mut lp = Problem::new(OptimizationDirection::Minimize);
    let y: Vec<_> = others
        .iter()
        .map(|q| lp.add_var(q.m0, (0.0, f64::INFINITY)))
        .collect();
    let mu = lp.add_var(1.0, (f64::NEG_INFINITY, f64::INFINITY));
    let terms = |coef: &dyn Fn(&Row<W>) -> f64| -> Vec<_> {
        y.iter()
            .zip(others)
            .map(|(&v, q)| (v, coef(q)))
            .filter(|(_, c)| *c != 0.0)
            .collect()
    };
    for t in acts.iter() {
        lp.add_constraint(terms(&|q| q.c(t)), ComparisonOp::Le, p.c(t));
    }
    for t in p.pre.iter() {
        let mut enabled = terms(&|q| q.pre(t));
        enabled.push((mu, 1.0));
        lp.add_constraint(&enabled, ComparisonOp::Ge, p.pre(t));
    }
    let z = match lp.solve() {
        Ok(outcome) => match outcome.solution() {
            Some(solution) => solution.objective(),
            None => return false,
        },
        Err(Error::Unbounded) => f64::NEG_INFINITY,
        // Infeasible, or a numerical failure: keep the place
        Err(_) => return false,
    };
    p.m0 >= z.max(0.0) - 1e-9
}

/// Whether `p` is implicit with respect to `others`, both for the initial marking and, in the
/// reverse net, for the final marking
fn implicit<const W: usize>(p: &Row<W>, others: &[Row<W>], acts: ActSet<W>) -> bool {
    implicit_for_m0(p, others, acts) && {
        let reversed: Vec<Row<W>> = others.iter().map(Row::reversed).collect();
        implicit_for_m0(&p.reversed(), &reversed, acts)
    }
}

/// Removes structurally implicit places, found by linear programming
#[derive(Debug, Clone, Copy)]
pub(crate) struct LpIpr {
    /// Check the places in parallel first
    pub(crate) parallel: bool,
}

impl<const W: usize> PostProcessor<W> for LpIpr {
    fn apply(&self, model: Model<W>, ctx: &PostContext<'_, W>) -> Model<W> {
        let log = ctx.log;
        let mut order: Vec<usize> = (0..model.places.len()).collect();
        order.sort_by_key(|&i| (std::cmp::Reverse(model.places[i].depth()), model.places[i]));
        let rows: Vec<Row<W>> = model.places.iter().map(Row::of).collect();
        // The source place enables ▶, the sink place collects from ■
        let fixed = [
            Row {
                post: ActSet::EMPTY,
                pre: ActSet::singleton(log.start()),
                m0: 1.0,
                mf: 0.0,
            },
            Row {
                post: ActSet::singleton(log.end()),
                pre: ActSet::EMPTY,
                m0: 0.0,
                mf: 1.0,
            },
        ];
        let acts = model
            .places
            .iter()
            .fold(ActSet::singleton(log.start()).with(log.end()), |a, p| {
                a.union(p.activities())
            });
        let mut present = vec![true; rows.len()];
        let check = |i: usize, present: &[bool]| {
            let others: Vec<Row<W>> = rows
                .iter()
                .enumerate()
                .filter(|&(j, _)| j != i && present[j])
                .map(|(_, r)| *r)
                .chain(fixed)
                .collect();
            implicit(&rows[i], &others, acts)
        };
        let flagged: Vec<bool> = if self.parallel {
            order.par_iter().map(|&i| check(i, &present)).collect()
        } else {
            order.iter().map(|&i| check(i, &present)).collect()
        };
        let mut removed_any = false;
        for (&i, flagged) in order.iter().zip(flagged) {
            // Until the first removal, the model is the one the flags were computed for
            if flagged && (!removed_any || check(i, &present)) {
                present[i] = false;
                removed_any = true;
            }
        }
        Model {
            places: model
                .places
                .into_iter()
                .zip(present)
                .filter_map(|(p, keep)| keep.then_some(p))
                .collect(),
            removed_activities: model.removed_activities,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::discovery::case_centric::est_miner::{
        evaluation::fitness::seq_log,
        implicit::{ImplicitnessChecker, PlaceIndex},
        log::{EstLog, SequenceLog},
        proposal::tree::TreeLimits,
    };

    fn place(log: &SequenceLog<2>, i: &[&str], o: &[&str]) -> Place<2> {
        let idx = |n: &&str| match *n {
            "▶" => log.start(),
            "■" => log.end(),
            x => log.activities().iter().position(|a| a == x).unwrap() as Act,
        };
        Place::new(i.iter().map(idx).collect(), o.iter().map(idx).collect())
    }

    fn reduce(log: &SequenceLog<2>, places: Vec<Place<2>>, parallel: bool) -> Vec<Place<2>> {
        let ctx = PostContext {
            log,
            complete: false,
            limits: TreeLimits::NONE,
        };
        LpIpr { parallel }
            .apply(
                Model {
                    places,
                    removed_activities: ActSet::EMPTY,
                },
                &ctx,
            )
            .places
    }

    #[test]
    fn sum_of_several_places_is_implicit() {
        // (a,b,c,d|b,c,d,e) carries the sum of the tokens of the chain a → b → c → d → e
        let log = seq_log(&["a", "b", "c", "d", "e"], &[("a b c d e", 1)]);
        let chain = vec![
            place(&log, &["▶"], &["a"]),
            place(&log, &["a"], &["b"]),
            place(&log, &["b"], &["c"]),
            place(&log, &["c"], &["d"]),
            place(&log, &["d"], &["e"]),
            place(&log, &["e"], &["■"]),
        ];
        let sum = place(&log, &["a", "b", "c", "d"], &["b", "c", "d", "e"]);
        // The pairwise criterion misses it
        let mut all = chain.clone();
        all.push(sum);
        let mut pairwise = ImplicitnessChecker::new(&log, false);
        assert!(!pairwise.is_implicit(&sum, &PlaceIndex::new(all.iter().copied())));
        for parallel in [false, true] {
            assert_eq!(reduce(&log, all.clone(), parallel), chain);
        }
    }

    #[test]
    fn restricting_places_stay() {
        let log = seq_log(&["a", "b", "c"], &[("a b c", 1), ("a c b", 1)]);
        let places = vec![
            place(&log, &["▶"], &["a"]),
            place(&log, &["a"], &["b"]),
            place(&log, &["a"], &["c"]),
            place(&log, &["b", "c"], &["■"]),
        ];
        assert_eq!(reduce(&log, places.clone(), true), places);
        // Without (▶|a), a could fire any time
        let rest = places[1..].to_vec();
        assert_eq!(reduce(&log, rest.clone(), true), rest);
    }

    #[test]
    fn places_keeping_tokens_stay() {
        let log = seq_log(&["a", "b"], &[("a b", 1)]);
        let ab = place(&log, &["a"], &["b"]);
        // (a,b|b) never blocks b next to (a|b), but keeps its token after b: without it, the net
        // would accept ⟨a, b⟩ and end empty, with it not
        let looped = place(&log, &["a", "b"], &["b"]);
        let start = place(&log, &["▶"], &["a"]);
        for parallel in [false, true] {
            let all = vec![start, ab, looped];
            assert_eq!(reduce(&log, all.clone(), parallel), all);
        }
    }

    #[test]
    fn duplicates_up_to_self_loops_go() {
        let log = seq_log(&["a", "b", "c"], &[("a b c", 1)]);
        let ac = place(&log, &["a"], &["c"]);
        // (a,b|b,c) carries the tokens of (a|c) and also restricts b
        let looped = place(&log, &["a", "b"], &["b", "c"]);
        let start = place(&log, &["▶"], &["a"]);
        for parallel in [false, true] {
            assert_eq!(
                reduce(&log, vec![start, ac, looped], parallel),
                vec![start, looped]
            );
        }
    }
}
