//! Partially ordered traces from timestamped event logs
//!
//! Two events are ordered if one ends before the other starts:
//! - [`PartialOrderMode::Timestamps`]: every event is atomic, so events with the same timestamp
//!   are concurrent,
//! - [`PartialOrderMode::Lifecycle`]: `start` and `complete` events (lifecycle transition) of
//!   the same activity are paired first-in-first-out into one activity instance spanning both
//!   timestamps. Instances that overlap are concurrent. Unpaired events are atomic instances.

use std::collections::{HashMap, VecDeque};

use chrono::{DateTime, FixedOffset};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::core::event_data::case_centric::{
    AttributeValue, Event, EventLog, EventLogClassifier, Trace, XESEditableAttribute,
};

use super::{
    Lpo, PartialOrderActivityProjection, PartialOrderError, PartialOrderEventLog, PartialOrderTrace,
};

/// Attribute added to an event of a [`PartialOrderTrace`] built by
/// [`PartialOrderEventLog::from_event_log`] if the trace already contains an identical event,
/// since events are identified by their hash
pub const PARTIAL_ORDER_EVENT_INDEX: &str = "__po_event_index";

/// How events are ordered
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
pub enum PartialOrderMode {
    /// Events are atomic; an event is before another one if its timestamp is earlier
    #[default]
    Timestamps,
    /// Start and complete events form activity instances; an instance is before another one
    /// if it completes before the other one starts
    Lifecycle,
}

/// Options for building partially ordered traces from an [`EventLog`]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(default)]
pub struct PartialOrderBuildOptions {
    /// Classifier for the activity of an event
    pub classifier: EventLogClassifier,
    /// Key of the timestamp attribute
    pub timestamp_key: String,
    /// Key of the lifecycle transition attribute (for [`PartialOrderMode::Lifecycle`])
    pub lifecycle_key: String,
    /// How events are ordered
    pub mode: PartialOrderMode,
}

impl Default for PartialOrderBuildOptions {
    fn default() -> Self {
        Self {
            classifier: EventLogClassifier::default(),
            timestamp_key: "time:timestamp".to_string(),
            lifecycle_key: "lifecycle:transition".to_string(),
            mode: PartialOrderMode::Timestamps,
        }
    }
}

/// An activity instance: its representative event and its time interval
struct Instance<'a> {
    event: &'a Event,
    start: DateTime<FixedOffset>,
    end: DateTime<FixedOffset>,
}

fn timestamp(e: &Event, key: &str) -> Result<DateTime<FixedOffset>, PartialOrderError> {
    e.attributes
        .get_by_key(key)
        .and_then(|a| a.value.try_as_date())
        .copied()
        .ok_or(PartialOrderError::MissingTimestamp)
}

fn instances<'a>(
    trace: &'a Trace,
    options: &PartialOrderBuildOptions,
) -> Result<Vec<Instance<'a>>, PartialOrderError> {
    // (position of the representative event, instance)
    let mut out: Vec<(usize, Instance<'a>)> = Vec::with_capacity(trace.events.len());
    let mut open: HashMap<String, VecDeque<(usize, DateTime<FixedOffset>)>> = HashMap::new();
    for (i, e) in trace.events.iter().enumerate() {
        let ts = timestamp(e, &options.timestamp_key)?;
        let lifecycle = match options.mode {
            PartialOrderMode::Timestamps => None,
            PartialOrderMode::Lifecycle => e
                .attributes
                .get_by_key(&options.lifecycle_key)
                .and_then(|a| a.value.try_as_string())
                .map(|s| s.to_lowercase()),
        };
        let activity = options.classifier.get_class_identity(e);
        match lifecycle.as_deref() {
            Some("start") => open.entry(activity).or_default().push_back((i, ts)),
            Some("complete") => {
                let start = open
                    .get_mut(&activity)
                    .and_then(|q| q.pop_front())
                    .map_or(ts, |(_, s)| s);
                out.push((
                    i,
                    Instance {
                        event: e,
                        start,
                        end: ts,
                    },
                ));
            }
            _ => out.push((
                i,
                Instance {
                    event: e,
                    start: ts,
                    end: ts,
                },
            )),
        }
    }
    // Starts without completion are atomic
    for (i, ts) in open.into_values().flatten() {
        out.push((
            i,
            Instance {
                event: &trace.events[i],
                start: ts,
                end: ts,
            },
        ));
    }
    out.sort_by_key(|(i, _)| *i);
    Ok(out.into_iter().map(|(_, inst)| inst).collect())
}

/// Pairs `(u, v)` of instances with `u` ending before `v` starts
fn relation(instances: &[Instance<'_>]) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    for (u, a) in instances.iter().enumerate() {
        for (v, b) in instances.iter().enumerate() {
            if a.end < b.start {
                out.push((u, v));
            }
        }
    }
    out
}

impl PartialOrderEventLog {
    /// Build partially ordered traces from the timestamps (and lifecycle transitions) of `log`
    ///
    /// With [`PartialOrderMode::Lifecycle`], each activity instance is represented by its
    /// complete event (or its only event). If a trace contains identical events, the later ones
    /// get the attribute [`PARTIAL_ORDER_EVENT_INDEX`] to keep them apart.
    pub fn from_event_log(
        log: &EventLog,
        options: &PartialOrderBuildOptions,
    ) -> Result<Self, PartialOrderError> {
        let mut out = PartialOrderEventLog::new();
        out.attributes = log.attributes.clone();
        for trace in &log.traces {
            let inst = instances(trace, options)?;
            let mut po = PartialOrderTrace::new();
            po.attributes = trace.attributes.clone();
            let mut events: Vec<Event> = Vec::with_capacity(inst.len());
            for (i, instance) in inst.iter().enumerate() {
                let mut e = instance.event.clone();
                if events.contains(&e) {
                    e.attributes.add_to_attributes(
                        PARTIAL_ORDER_EVENT_INDEX.to_string(),
                        AttributeValue::Int(i as i64),
                    );
                }
                po.add_event(&e);
                events.push(e);
            }
            for (u, v) in relation(&inst) {
                po.add_partial_relation(&events[u], &events[v]);
            }
            out.traces_mut().push(po);
        }
        Ok(out)
    }
}

impl PartialOrderActivityProjection {
    /// Build the projection of partially ordered traces directly from the timestamps (and
    /// lifecycle transitions) of `log`, see [`PartialOrderEventLog::from_event_log`]
    pub fn from_event_log(
        log: &EventLog,
        options: &PartialOrderBuildOptions,
    ) -> Result<Self, PartialOrderError> {
        let mut activities: Vec<String> = Vec::new();
        let mut act_index: HashMap<String, usize> = HashMap::new();
        let mut lpos = Vec::with_capacity(log.traces.len());
        for trace in &log.traces {
            let inst = instances(trace, options)?;
            let labels = inst
                .iter()
                .map(|i| {
                    let name = options.classifier.get_class_identity(i.event);
                    *act_index.entry(name.clone()).or_insert_with(|| {
                        activities.push(name);
                        activities.len() - 1
                    })
                })
                .collect();
            lpos.push(Lpo::new(labels, &relation(&inst))?);
        }
        Ok(Self::from_lpos(activities, lpos))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::event_data::case_centric::{Attribute, Attributes};
    use chrono::TimeZone;

    fn event(act: &str, minute: u32, lifecycle: Option<&str>) -> Event {
        let mut attributes: Attributes = vec![
            Attribute::new("concept:name".into(), AttributeValue::String(act.into())),
            Attribute::new(
                "time:timestamp".into(),
                AttributeValue::Date(
                    FixedOffset::east_opt(0)
                        .unwrap()
                        .with_ymd_and_hms(2024, 1, 1, 0, minute, 0)
                        .unwrap(),
                ),
            ),
        ];
        if let Some(l) = lifecycle {
            attributes.push(Attribute::new(
                "lifecycle:transition".into(),
                AttributeValue::String(l.into()),
            ));
        }
        Event { attributes }
    }

    fn log(traces: Vec<Vec<Event>>) -> EventLog {
        let mut log = EventLog::new();
        for events in traces {
            log.traces.push(Trace {
                attributes: Attributes::new(),
                events,
            });
        }
        log
    }

    #[test]
    fn equal_timestamps_are_concurrent() {
        let l = log(vec![vec![
            event("a", 0, None),
            event("b", 1, None),
            event("c", 1, None),
            event("d", 2, None),
        ]]);
        let p = PartialOrderActivityProjection::from_event_log(&l, &Default::default()).unwrap();
        let (lpo, _) = &p.variants[0];
        let idx = |n: &str| {
            lpo.labels()
                .iter()
                .position(|&l| p.activities[l] == n)
                .unwrap()
        };
        assert!(lpo.is_below(idx("a"), idx("b")));
        assert!(!lpo.is_below(idx("b"), idx("c")) && !lpo.is_below(idx("c"), idx("b")));
        assert!(lpo.is_below(idx("c"), idx("d")));
        assert_eq!(lpo.successors(idx("a")).len(), 2);
    }

    #[test]
    fn overlapping_instances_are_concurrent() {
        // a: [0, 5], b: [1, 2], c: [6, 7]: a and b overlap, both before c
        let l = log(vec![vec![
            event("a", 0, Some("start")),
            event("b", 1, Some("start")),
            event("b", 2, Some("complete")),
            event("a", 5, Some("complete")),
            event("c", 6, Some("start")),
            event("c", 7, Some("complete")),
        ]]);
        let options = PartialOrderBuildOptions {
            mode: PartialOrderMode::Lifecycle,
            ..Default::default()
        };
        let p = PartialOrderActivityProjection::from_event_log(&l, &options).unwrap();
        let (lpo, _) = &p.variants[0];
        assert_eq!(lpo.len(), 3);
        let idx = |n: &str| {
            lpo.labels()
                .iter()
                .position(|&l| p.activities[l] == n)
                .unwrap()
        };
        assert!(!lpo.is_below(idx("a"), idx("b")) && !lpo.is_below(idx("b"), idx("a")));
        assert!(lpo.is_below(idx("a"), idx("c")) && lpo.is_below(idx("b"), idx("c")));

        // The same through `PartialOrderEventLog`
        let po = PartialOrderEventLog::from_event_log(&l, &options).unwrap();
        assert_eq!(po.traces()[0].event_map.len(), 3);
        let via = PartialOrderActivityProjection::from_partial_order_log(&po, &Default::default())
            .unwrap();
        assert!(via.variants[0].0.is_isomorphic(lpo));
    }

    #[test]
    fn identical_events_stay_distinct() {
        let l = log(vec![vec![event("a", 0, None), event("a", 0, None)]]);
        let po = PartialOrderEventLog::from_event_log(&l, &Default::default()).unwrap();
        assert_eq!(po.traces()[0].event_map.len(), 2);
        assert!(po.traces()[0].partial_relations.is_empty());
    }

    #[test]
    fn missing_timestamps_are_an_error() {
        let mut e = event("a", 0, None);
        e.attributes.retain(|a| a.key != "time:timestamp");
        assert_eq!(
            PartialOrderActivityProjection::from_event_log(
                &log(vec![vec![e]]),
                &Default::default()
            )
            .unwrap_err(),
            PartialOrderError::MissingTimestamp
        );
    }
}
