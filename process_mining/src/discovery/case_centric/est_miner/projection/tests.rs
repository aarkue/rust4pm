//! Projection discovery on the examples of the paper and on random logs

use std::collections::BTreeSet;

use super::*;

fn log_of(variants: &[(&str, u64)]) -> EventLogActivityProjection {
    let mut acts: BTreeSet<String> = BTreeSet::new();
    for (t, _) in variants {
        acts.extend(t.split_whitespace().map(|s| s.to_string()));
    }
    let activities: Vec<String> = acts.into_iter().collect();
    let act_to_index = activities
        .iter()
        .enumerate()
        .map(|(i, a)| (a.clone(), i))
        .collect();
    let traces = variants
        .iter()
        .map(|(t, w)| {
            (
                t.split_whitespace()
                    .map(|a| activities.iter().position(|x| x == a).unwrap())
                    .collect(),
                *w,
            )
        })
        .collect();
    EventLogActivityProjection {
        activities,
        act_to_index,
        traces,
    }
}

/// The traces a net accepts, of at most `max_len` activities, as space-separated names
fn language(run: &Run, net: &Net, max_len: usize) -> BTreeSet<String> {
    let alphabet: Vec<usize> = (0..run.labels.len()).collect();
    net.language(&alphabet, max_len)
        .into_iter()
        .map(|w| {
            w.iter()
                .map(|&a| run.labels[a].as_str())
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect()
}

/// Whether two places with the same non-loop arcs share a looping transition (one of the loops
/// would be implicit: blocks of a partition must be disjoint)
fn overlapping_blocks(net: &Net) -> bool {
    let places: Vec<(BTreeSet<usize>, BTreeSet<usize>, BTreeSet<usize>)> = net
        .places()
        .filter(|p| !net.initial.contains(p) && !net.fin.contains(p))
        .map(|p| {
            let (i, o) = (net.producers(p), net.consumers(p));
            let looping: BTreeSet<usize> = i.intersection(&o).copied().collect();
            (
                i.difference(&looping).copied().collect(),
                o.difference(&looping).copied().collect(),
                looping,
            )
        })
        .collect();
    places.iter().enumerate().any(|(k, (i, o, l))| {
        places[k + 1..]
            .iter()
            .any(|(i2, o2, l2)| i == i2 && o == o2 && !l.is_disjoint(l2))
    })
}

fn traces(variants: &[(&str, u64)]) -> BTreeSet<String> {
    variants.iter().map(|(t, _)| t.to_string()).collect()
}

fn mine(variants: &[(&str, u64)], options: &ProjectionOptions) -> Run {
    // The same base net with and without the `est-lp` feature
    let config = EstMinerConfig {
        lp_implicit_places: false,
        ..Default::default()
    };
    run(&log_of(variants), &config, options, &Control::new()).unwrap()
}

#[test]
fn optional_activity_becomes_skippable() {
    // L_b (Sec. 3, Fig. 1b): e is optional between a and c, or b and d; the eST-Miner models it
    // with a self-loop, which allows e any number of times
    let lb = [("a c", 1), ("b d", 1), ("a e c", 1), ("b e d", 1)];
    let r = mine(&lb, &ProjectionOptions::default());
    assert!(language(&r, &r.base, 5).contains("a e e c"));
    assert_eq!(language(&r, &r.net, 5), traces(&lb));
    assert_eq!(r.result.replaced.len(), 1, "{:?}", r.result.replaced);
    assert_eq!(r.result.replaced[0].looping, vec!["e".to_string()]);
    assert_eq!(r.result.replaced[0].empty_traces, 2);
}

#[test]
fn nested_projection_rediscovers_l1() {
    // L_1 (Fig. 3a): after e, f or g is optional. The projection log of the flower place is
    // [⟨⟩², ⟨e⟩², ⟨e,f⟩², ⟨e,g⟩²]; its net has a flower place for f and g again (Fig. 4a),
    // which is replaced by a net on [⟨⟩², ⟨f⟩², ⟨g⟩²] (Fig. 4b). The result replays exactly L_1
    // (Fig. 5b).
    let l1 = [
        ("a c", 1),
        ("b d", 1),
        ("a e c", 1),
        ("b e d", 1),
        ("a e f c", 1),
        ("b e f d", 1),
        ("a e g c", 1),
        ("b e g d", 1),
    ];
    let r = mine(&l1, &ProjectionOptions::default());
    assert_eq!(language(&r, &r.net, 6), traces(&l1));
    let depths: BTreeSet<usize> = r.result.replaced.iter().map(|p| p.depth).collect();
    assert_eq!(depths, BTreeSet::from([0, 1]), "{:?}", r.result.replaced);
    // Without recursion, f and g may repeat
    let flat = mine(
        &l1,
        &ProjectionOptions {
            max_recursion: 1,
            ..Default::default()
        },
    );
    assert!(language(&flat, &flat.net, 6).contains("a e f f c"));
    assert!(!language(&flat, &flat.net, 6).contains("a e e c"));
}

#[test]
fn k_loops_are_merged_first() {
    // L_c (Fig. 3b): e, f and g are optional in this order. The eST-Miner finds a 2-loop over
    // (▶,f|c,d,e) and (e|f) (a different one than in the paper) and a self-loop on g
    let lc = [
        ("a c", 1),
        ("a e f c", 1),
        ("a e f g c", 1),
        ("b d", 1),
        ("b e f d", 1),
        ("b e f g d", 1),
    ];
    let plain = mine(&lc, &ProjectionOptions::default());
    let merged = mine(
        &lc,
        &ProjectionOptions {
            merge_k_loops: true,
            ..Default::default()
        },
    );
    // The 2-loop of (▶,f|c,d,e) and (e|f) is merged, its loops e, f are projected
    let ef = |p: &DiscoveredPlace| p.outputs.contains(&"e".to_string()) || p.inputs == ["e"];
    assert!(merged
        .result
        .merged_k_loops
        .iter()
        .any(|group| group.len() == 2 && group.iter().all(ef)));
    assert!(merged
        .result
        .replaced
        .iter()
        .any(|p| p.looping == vec!["e".to_string(), "f".to_string()] && p.empty_traces == 2));
    let base = language(&plain, &plain.base, 6);
    for r in [&plain, &merged] {
        let lang = language(r, &r.net, 6);
        assert!(traces(&lc).is_subset(&lang));
        assert!(lang.is_subset(&base));
        assert!(base.contains("a g g c") && !lang.contains("a g g c"));
    }
}

#[test]
fn flowers_without_structure_stay() {
    // b and c occur in any order and number between a and d: the projection log is mined into
    // a flower again, which would not improve precision
    let log = [
        ("a d", 1),
        ("a b d", 1),
        ("a c d", 1),
        ("a b c d", 1),
        ("a c b d", 1),
        ("a b b d", 1),
        ("a c c d", 1),
        ("a b c b d", 1),
        ("a c b c d", 1),
        ("a b b c c d", 1),
    ];
    let r = mine(&log, &ProjectionOptions::default());
    assert!(r.result.replaced.is_empty(), "{:?}", r.result.replaced);
    assert_eq!(r.net.size(), r.base.size());
}

#[test]
fn flowers_are_partitioned_if_projection_does_not_improve_them() {
    // The variants of the BPI Challenge 2017 offer log (c: create offer, k: created, m/o: sent
    // by mail and online/online only, r: returned, a: accepted, x: cancelled, f: refused). The
    // eST-Miner's flower over m, o, r, a, x, f projects to a flower again; split into the places
    // it was merged from, parts of it are replaced (the paper partitions it by hand)
    let log = [
        ("c k m x", 16365),
        ("c k m r a", 16299),
        ("c k m r f", 3532),
        ("c k m r x", 2393),
        ("c k x", 1203),
        ("c k m f", 962),
        ("c k o r a", 929),
        ("c k o x", 875),
        ("c k m", 108),
        ("c k o f", 101),
        ("c k o r x", 62),
        ("c k f", 59),
        ("c k m r", 48),
        ("c k o r f", 41),
        ("c k o", 17),
        ("c k o r", 1),
    ];
    let options = ProjectionOptions::default();
    let r = run(
        &log_of(&log),
        &EstMinerConfig {
            max_depth: Some(6),
            lp_implicit_places: false,
            ..Default::default()
        },
        &options,
        &Control::new(),
    )
    .unwrap();
    assert!(r.result.replaced.len() >= 2, "{:?}", r.result.replaced);
    assert!(!overlapping_blocks(&r.net));
    let base = language(&r, &r.base, 6);
    let result = language(&r, &r.net, 6);
    assert!(traces(&log).is_subset(&result));
    assert!(result.is_subset(&base) && result.len() < base.len());
}

/// A small xorshift generator
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

#[test]
fn fitness_and_precision_are_preserved_on_random_logs() {
    let mut rng = Rng(0x5EED_1234_ABCD);
    let names = ["a", "b", "c", "d"];
    let mut replaced_some = false;
    for round in 0..60 {
        let variants: Vec<String> = (0..1 + rng.below(5))
            .map(|_| {
                let len = 1 + rng.below(5) as usize;
                (0..len)
                    .map(|_| names[rng.below(2 + round % 3) as usize])
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .collect();
        let log: Vec<(&str, u64)> = variants.iter().map(|t| (t.as_str(), 1)).collect();
        for merge_k_loops in [false, true] {
            let options = ProjectionOptions {
                merge_k_loops,
                reduce_silent_transitions: false,
                ..Default::default()
            };
            let r = mine(&log, &options);
            for (t, _) in &log {
                let ids: Vec<usize> = t
                    .split_whitespace()
                    .map(|a| r.labels.iter().position(|l| l == a).unwrap())
                    .collect();
                assert!(r.net.accepts(&ids), "round {round}: {t} not replayable");
            }
            let result = language(&r, &r.net, 5);
            if !merge_k_loops {
                // Theorem 4.2: no new behavior
                let base = language(&r, &r.base, 5);
                assert!(
                    result.is_subset(&base),
                    "round {round}: {result:?} ⊄ {base:?}"
                );
            }
            assert!(!overlapping_blocks(&r.net), "round {round}");
            // Fusing silent transitions does not change the language
            let mut reduced = r.net.clone();
            reduced.reduce_silent();
            assert_eq!(language(&r, &reduced, 5), result, "round {round}");
            replaced_some |= !r.result.replaced.is_empty();
        }
    }
    assert!(replaced_some);
}

#[test]
fn projection_needs_tau_one() {
    let config = EstMinerConfig {
        tau: 0.8,
        ..Default::default()
    };
    assert!(matches!(
        discover_est_projection(
            &log_of(&[("a b", 1)]),
            &config,
            &ProjectionOptions::default()
        ),
        Err(EstError::IncompatibleOptions(_))
    ));
}

#[test]
fn result_net_has_the_reported_size() {
    let lb = [("a c", 1), ("b d", 1), ("a e c", 1), ("b e d", 1)];
    let r = discover_est_projection(
        &log_of(&lb),
        &EstMinerConfig::default(),
        &ProjectionOptions::default(),
    )
    .unwrap();
    assert_eq!(r.net.net.places().len(), r.places);
    assert_eq!(r.net.net.transitions().len(), r.transitions);
    // Silent start, end and skip transitions
    let silent = r
        .net
        .net
        .transitions()
        .filter(|(_, t)| t.label.is_none())
        .count();
    assert!(silent >= 3);
}

#[cfg(feature = "bindings")]
#[test]
fn binding_is_registered_and_callable() {
    use crate::bindings::{call_resolved, get_fn_binding, AppState, RegistryItem};
    let state = AppState::default();
    let log = crate::event_log!(["a", "c"], ["b", "d"], ["a", "e", "c"], ["b", "e", "d"]);
    state.add("log", RegistryItem::EventLog(log));
    let binding = get_fn_binding("process_mining::discover_est_projection_net").unwrap();
    let out = call_resolved(
        binding,
        &serde_json::json!({ "log": "log", "options": { "max_recursion": 2 } }),
        &state,
    )
    .unwrap();
    let net: AcceptingPetriNet = serde_json::from_slice(&out).unwrap();
    // e is skippable: besides start and end, a silent transition
    let silent = net
        .net
        .transitions()
        .filter(|(_, t)| t.label.is_none())
        .count();
    assert!(silent >= 3, "{silent}");
}
