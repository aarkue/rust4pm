//! Sigmoid delta place selection (Mannel & van der Aalst, 2024, Sec. 6)
//!
//! For the selected places `P` and a fitting place `p` (Def. 6.1):
//! - `keep(P, p) ⇔ |fitting(P) ∩ fitting(p)| ≥ τ · |L|`; otherwise `p` is discarded,
//! - `add(P, p) ⇔ keep(P, p) ∧ |fitting(P)| − |fitting(P) ∩ fitting(p)| ≤ adapt(δ, p) · |L|`;
//!   otherwise `p` is queued and re-evaluated whenever the traversal reaches a new level.

use super::{
    super::{config::SigmoidDelta, evaluation::fitness::frac_ge, log::EstLog, place::Place},
    Candidate, ComposeContext, Composer, Decision, PlaceId, PlaceSet,
};

/// Sigmoid modifier `2 / (1 + e^(−s/k · (d − k))) − 1` for a place with `k` activities at tree
/// depth `d`; `0` at `d = k`, approaching `1` for larger `d`
pub(crate) fn sigmoid_modifier(steepness: f64, place_size: usize, depth: usize) -> f64 {
    let k = place_size as f64;
    let x = -(steepness / k) * (depth as f64 - k);
    (2.0 / (1.0 + x.exp()) - 1.0).max(0.0)
}

/// The delta place selection composer
#[derive(Debug)]
pub(crate) struct DeltaComposer<'a, const W: usize> {
    weights: &'a [u64],
    total: u64,
    tau: f64,
    config: SigmoidDelta,
    /// Per variant: number of selected places that cannot replay it
    blocked: Vec<u32>,
    /// Number of traces all selected places can replay, `|fitting(P)|`
    fitting_total: u64,
    queue: Vec<Candidate<W>>,
}

impl<'a, const W: usize> DeltaComposer<'a, W> {
    /// A composer for `log`, threshold `tau` and `config`
    pub(crate) fn new(log: &'a dyn EstLog<W>, tau: f64, config: SigmoidDelta) -> Self {
        DeltaComposer {
            weights: log.weights(),
            total: log.total_weight(),
            tau,
            config,
            blocked: vec![0; log.num_variants()],
            fitting_total: log.total_weight(),
            queue: Vec::new(),
        }
    }

    fn sort_queue(&mut self) {
        self.queue.sort_by(|a, b| {
            a.place
                .depth()
                .cmp(&b.place.depth())
                .then_with(|| b.eval.fitting_traces.cmp(&a.eval.fitting_traces))
                .then_with(|| a.place.cmp(&b.place))
        });
    }

    fn adapt(&self, place: &Place<W>, depth: usize) -> f64 {
        self.config.delta * sigmoid_modifier(self.config.steepness, place.depth(), depth)
    }
}

impl<const W: usize> Composer<W> for DeltaComposer<'_, W> {
    fn deliberate(
        &mut self,
        cand: &Candidate<W>,
        _places: &PlaceSet<W>,
        ctx: &ComposeContext,
    ) -> Decision {
        // Traces both P and the candidate can replay: those P can replay, minus those among
        // them the candidate cannot replay
        let lost: u64 = cand
            .eval
            .unfitting_variants
            .iter()
            .filter(|&&v| self.blocked[v as usize] == 0)
            .map(|&v| self.weights[v as usize])
            .sum();
        let both = self.fitting_total - lost;
        if !frac_ge(both, self.total, self.tau) {
            return Decision::Reject;
        }
        if lost as f64 <= self.adapt(&cand.place, ctx.depth) * self.total as f64 + 1e-9 {
            Decision::Accept
        } else {
            Decision::Defer
        }
    }

    fn accepted(
        &mut self,
        id: PlaceId,
        places: &PlaceSet<W>,
        _ctx: &ComposeContext,
    ) -> Vec<PlaceId> {
        for &v in &places.get(id).unwrap().eval.unfitting_variants {
            let v = v as usize;
            if self.blocked[v] == 0 {
                self.fitting_total -= self.weights[v];
            }
            self.blocked[v] += 1;
        }
        Vec::new()
    }

    fn removed(&mut self, cand: &Candidate<W>, _places: &PlaceSet<W>) {
        for &v in &cand.eval.unfitting_variants {
            let v = v as usize;
            self.blocked[v] -= 1;
            if self.blocked[v] == 0 {
                self.fitting_total += self.weights[v];
            }
        }
    }

    fn defer(&mut self, cand: Candidate<W>) {
        self.queue.push(cand);
        if let Some(limit) = self.config.queue_limit {
            if self.queue.len() > limit {
                self.sort_queue();
                self.queue.truncate(limit);
            }
        }
    }

    fn take_deferred(&mut self) -> Vec<Candidate<W>> {
        self.sort_queue();
        std::mem::take(&mut self.queue)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sigmoid_modifier_shape() {
        for k in 2..5 {
            assert_eq!(sigmoid_modifier(1.0, k, k), 0.0);
            let mut last = 0.0;
            for d in k + 1..=12 {
                let m = sigmoid_modifier(1.0, k, d);
                assert!(m > last && m < 1.0);
                last = m;
            }
        }
        // Simpler places are allowed more loss at the same depth
        assert!(sigmoid_modifier(2.0, 2, 5) > sigmoid_modifier(2.0, 4, 5));
        // Steeper growth with larger s
        assert!(sigmoid_modifier(5.0, 2, 3) > sigmoid_modifier(1.0, 2, 3));
        assert!(sigmoid_modifier(5.0, 2, 40) > 0.999);
    }
}
