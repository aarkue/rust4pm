//! Activity orderings `>_i` and `>_o` of the candidate tree
//!
//! We use the average first occurrence index ordering of Mannel, Epstein & van der Aalst,
//! "Improving the State-Space Traversal of the eST-Miner by Exploiting Underlying Log
//! Structures" (Def. 6, 7), which skipped the most candidates in their evaluation:
//!
//! `avgFOI(a) > avgFOI(b) ⇔ a <_i b ⇔ a >_o b`
//!
//! Ranks are positions in ascending order: `rank(a) > rank(b) ⇔ a > b`. Children in the tree
//! only add activities of a larger rank than all current ones. Ties are broken by activity name
//! for deterministic results.

use super::super::{act_set::Act, log::EstLog};

/// Ranks of all activities in the ingoing and outgoing orderings
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Ranks {
    /// `in_rank[a]`: position of `a` in `>_i` (ascending)
    pub(crate) in_rank: Vec<u16>,
    /// `out_rank[a]`: position of `a` in `>_o` (ascending)
    pub(crate) out_rank: Vec<u16>,
    /// Activities sorted by ascending `in_rank`
    pub(crate) by_in_rank: Vec<Act>,
    /// Activities sorted by ascending `out_rank`
    pub(crate) by_out_rank: Vec<Act>,
}

/// Average first occurrence index of every activity, weighted by trace frequency
pub(crate) fn average_first_occurrence<const W: usize, L: EstLog<W> + ?Sized>(log: &L) -> Vec<f64> {
    let n = log.num_activities();
    let mut sum = vec![0.0; n];
    let mut traces = vec![0u64; n];
    for (v, &w) in log.weights().iter().enumerate() {
        for (a, idx) in log.first_occurrences(v) {
            sum[a as usize] += idx * w as f64;
            traces[a as usize] += w;
        }
    }
    (0..n)
        .map(|a| {
            if traces[a] == 0 {
                f64::INFINITY
            } else {
                sum[a] / traces[a] as f64
            }
        })
        .collect()
}

/// avgFOI ranks of the activities of `log`
pub(crate) fn avg_foi_ranks<const W: usize, L: EstLog<W> + ?Sized>(log: &L) -> Ranks {
    let foi = average_first_occurrence(log);
    let names = log.activities();
    let n = names.len();
    // `a >_i b ⇔ avgFOI(a) < avgFOI(b)`: ascending in `>_i` is descending avgFOI
    let mut by_in_rank: Vec<Act> = (0..n as Act).collect();
    by_in_rank.sort_by(|&a, &b| {
        foi[b as usize]
            .total_cmp(&foi[a as usize])
            .then_with(|| names[a as usize].cmp(&names[b as usize]))
    });
    // `a >_o b ⇔ avgFOI(a) > avgFOI(b)`: ascending in `>_o` is ascending avgFOI
    let mut by_out_rank: Vec<Act> = (0..n as Act).collect();
    by_out_rank.sort_by(|&a, &b| {
        foi[a as usize]
            .total_cmp(&foi[b as usize])
            .then_with(|| names[a as usize].cmp(&names[b as usize]))
    });
    let mut in_rank = vec![0u16; n];
    let mut out_rank = vec![0u16; n];
    for (r, &a) in by_in_rank.iter().enumerate() {
        in_rank[a as usize] = r as u16;
    }
    for (r, &a) in by_out_rank.iter().enumerate() {
        out_rank[a as usize] = r as u16;
    }
    Ranks {
        in_rank,
        out_rank,
        by_in_rank,
        by_out_rank,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::discovery::case_centric::est_miner::evaluation::fitness::seq_log;

    #[test]
    fn avg_foi_of_order_paper_example() {
        // L = [<▶,a,b,b,■>, <▶,c,b,b,b,b,■>^3]
        let log = seq_log(&["a", "b", "c"], &[("a b b", 1), ("c b b b b", 3)]);
        let foi = average_first_occurrence(&log);
        let idx = |n: &str| log.activities().iter().position(|a| a == n).unwrap();
        assert_eq!(foi[idx("__START")], 1.0);
        assert_eq!(foi[idx("a")], 2.0);
        assert_eq!(foi[idx("c")], 2.0);
        assert_eq!(foi[idx("b")], 3.0);
        // ■ is at index 5 once and index 7 three times
        assert_eq!(foi[idx("__END")], (5.0 + 3.0 * 7.0) / 4.0);

        let r = avg_foi_ranks(&log);
        // Outgoing: early activities first (ascending avgFOI), ties by name
        let names: Vec<&str> = r
            .by_out_rank
            .iter()
            .map(|&a| log.activities()[a as usize].as_str())
            .collect();
        assert_eq!(names, vec!["__START", "a", "c", "b", "__END"]);
        // Ingoing: late activities first
        let names: Vec<&str> = r
            .by_in_rank
            .iter()
            .map(|&a| log.activities()[a as usize].as_str())
            .collect();
        assert_eq!(names, vec!["__END", "b", "a", "c", "__START"]);
    }
}
