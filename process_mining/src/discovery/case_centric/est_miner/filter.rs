//! Activity filtering before mining: keep only the activities occurring in the most traces
//!
//! The eST-Miner's candidate space grows exponentially with the number of activities, so for
//! logs with many activities, mining the most frequent ones is often the only feasible option.
//! Events of the other activities are removed from the traces (projection), they do not become
//! part of the net.

use crate::core::event_data::case_centric::utils::{
    activity_log::ActivityLog, partial_orders::PartialOrderActivityProjection,
};

/// Which activities to keep: those occurring in some trace and, with `max`, the `max` occurring
/// in the most traces (ties broken by name)
///
/// `trace_frequency[a]` is the number of traces containing activity `a`. Returns the mask and the
/// sorted names of the occurring activities that were dropped.
pub(crate) fn keep_most_frequent(
    labels: &[String],
    trace_frequency: &[u64],
    max: Option<usize>,
) -> (Vec<bool>, Vec<String>) {
    let mut occurring: Vec<usize> = (0..labels.len())
        .filter(|&a| trace_frequency[a] > 0)
        .collect();
    occurring.sort_by(|&a, &b| {
        trace_frequency[b]
            .cmp(&trace_frequency[a])
            .then_with(|| labels[a].cmp(&labels[b]))
    });
    let kept = max.unwrap_or(usize::MAX).min(occurring.len());
    let mut keep = vec![false; labels.len()];
    for &a in &occurring[..kept] {
        keep[a] = true;
    }
    let mut dropped: Vec<String> = occurring[kept..]
        .iter()
        .map(|&a| labels[a].clone())
        .collect();
    dropped.sort();
    (keep, dropped)
}

/// Number of traces containing each activity of `log`
fn activity_log_trace_frequencies(log: &ActivityLog) -> Vec<u64> {
    let mut freq = vec![0u64; log.alphabet_size()];
    let mut seen = vec![usize::MAX; log.alphabet_size()];
    for (i, v) in log.variants().iter().enumerate() {
        for &a in &v.activities {
            if seen[a] != i {
                seen[a] = i;
                freq[a] += v.count;
            }
        }
    }
    freq
}

/// `log` restricted to the `max` activities occurring in the most traces, and the names of the
/// dropped activities
pub(crate) fn filter_activity_log(
    labels: &[String],
    log: &ActivityLog,
    max: Option<usize>,
) -> (Option<ActivityLog>, Vec<String>) {
    let (keep, dropped) = keep_most_frequent(labels, &activity_log_trace_frequencies(log), max);
    if dropped.is_empty() {
        return (None, dropped);
    }
    let filtered = log.derive(log.variants().iter().map(|v| {
        (
            v.activities.iter().copied().filter(|&a| keep[a]).collect(),
            v.count,
        )
    }));
    (Some(filtered), dropped)
}

/// Which activities of the partial orders to keep, see [`keep_most_frequent`]
pub(crate) fn partial_order_keep(
    log: &PartialOrderActivityProjection,
    max: Option<usize>,
) -> (Vec<bool>, Vec<String>) {
    let mut freq = vec![0u64; log.activities.len()];
    let mut seen = vec![usize::MAX; log.activities.len()];
    for (i, (lpo, w)) in log.variants.iter().enumerate() {
        for &a in lpo.labels() {
            if seen[a] != i {
                seen[a] = i;
                freq[a] += w;
            }
        }
    }
    keep_most_frequent(&log.activities, &freq, max)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_the_most_frequent_activities() {
        let labels: Vec<String> = ["a", "b", "c", "d"].iter().map(|s| s.to_string()).collect();
        let (keep, dropped) = keep_most_frequent(&labels, &[5, 9, 5, 0], Some(2));
        // b (9), then a before c by name; d never occurs
        assert_eq!(keep, vec![true, true, false, false]);
        assert_eq!(dropped, vec!["c".to_string()]);
        let (keep, dropped) = keep_most_frequent(&labels, &[5, 9, 5, 0], None);
        assert_eq!(keep, vec![true, true, true, false]);
        assert!(dropped.is_empty());
    }

    #[test]
    fn filtering_projects_traces() {
        let labels: Vec<String> = ["a", "b", "x"].iter().map(|s| s.to_string()).collect();
        let log = ActivityLog::new(3, [(vec![0, 2, 1], 3), (vec![0, 1], 2), (vec![2], 1)]);
        let (filtered, dropped) = filter_activity_log(&labels, &log, Some(2));
        assert_eq!(dropped, vec!["x".to_string()]);
        let filtered = filtered.unwrap();
        // <a,x,b> and <a,b> merge; <x> becomes empty
        assert_eq!(filtered.num_traces(), 6);
        assert_eq!(filtered.variants().len(), 2);
        assert!(filtered.contains_empty_trace());
    }
}
