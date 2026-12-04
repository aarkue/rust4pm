//! Uniwired discovery (Mannel & van der Aalst, "Finding Uniwired Petri Nets Using eST-Miner")

use super::*;
use crate::discovery::case_centric::est_miner::uniwired::{
    DirectlyFollows, UniwiredComposer, Wires,
};

/// The places a uniwired breadth-first traversal selects (before post-processing), and the
/// number of evaluated candidates
fn uniwired_places(
    log: &SequenceLog<2>,
    tau: f64,
    limits: TreeLimits,
    prune: bool,
    parallel: bool,
) -> (Vec<Place<2>>, u64) {
    let tree = CandidateTree::new(avg_foi_ranks(log), log.start(), log.end(), limits, None);
    let chain: Vec<Box<dyn Composer<2>>> =
        vec![Box::new(UniwiredComposer::new(log.num_activities()))];
    let mut targets =
        Compositions::new([(Composition::new(chain), 0)]).ordered_by(DirectlyFollows::new(log));
    targets.prune = prune;
    let counters = Counters::default();
    let settings = SearchSettings {
        tau,
        parallel,
        deadline: None,
    };
    run_bfs(
        log,
        &tree,
        &settings,
        &mut targets,
        &counters,
        &Control::new(),
    )
    .unwrap();
    let composition = targets.targets.pop().unwrap().composition;
    (
        composition.finish().into_iter().map(|c| c.place).collect(),
        counters
            .evaluated
            .load(std::sync::atomic::Ordering::Relaxed),
    )
}

/// Whether no pair of activities is wired by two of `places`, and no place has a self-loop
fn is_uniwired(places: &[Place<2>]) -> bool {
    let mut wired = HashSet::new();
    for p in places {
        if p.input.intersects(p.output) {
            return false;
        }
        for a in p.input.iter() {
            for b in p.output.iter() {
                if !wired.insert((a, b)) {
                    return false;
                }
            }
        }
    }
    true
}

const LIMITS: [TreeLimits; 2] = [
    TreeLimits::NONE,
    TreeLimits {
        max_depth: 3,
        max_in: usize::MAX,
        max_out: usize::MAX,
    },
];

#[test]
fn selection_is_uniwired_and_maximal() {
    // Lemma 3: no fitting place (without self-loops) can be added without making the net
    // biwired
    let mut rng = Rng(0xC0FF_EE11);
    let mut selected_some = false;
    for round in 0..80 {
        let log = random_log(&mut rng, 2 + round % 3);
        for tau in [1.0, 0.8, 0.5] {
            for limits in LIMITS {
                let (places, _) = uniwired_places(&log, tau, limits, true, false);
                assert!(is_uniwired(&places), "round {round}: {places:?}");
                let mut wires = Wires::<2>::self_loops(log.num_activities());
                for p in &places {
                    wires.add(p);
                }
                for q in brute_force_fitting(&log, tau, limits) {
                    assert!(
                        places.contains(&q) || wires.biwires(&q),
                        "round {round}, tau {tau}: {q:?} could be added to {places:?}"
                    );
                }
                selected_some |= places.len() > 1;
            }
        }
    }
    assert!(selected_some);
}

#[test]
fn pruning_only_saves_evaluations() {
    let mut rng = Rng(0xBADC_0DE5);
    let (mut with, mut without) = (0, 0);
    for round in 0..60 {
        let log = random_log(&mut rng, 2 + round % 3);
        for tau in [1.0, 0.7] {
            for limits in LIMITS {
                let (pruned, e1) = uniwired_places(&log, tau, limits, true, true);
                let (full, e2) = uniwired_places(&log, tau, limits, false, false);
                assert_eq!(pruned, full, "round {round}, tau {tau}");
                assert!(e1 <= e2);
                with += e1;
                without += e2;
            }
        }
    }
    assert!(with < without, "pruning never skipped a candidate");
}

/// The places of `r` as (non-loop inputs, non-loop outputs, self-loops), sorted names
fn split(r: &EstResult) -> Vec<(Vec<String>, Vec<String>, Vec<String>)> {
    r.places
        .iter()
        .map(|p| {
            let loops: Vec<String> = p
                .inputs
                .iter()
                .filter(|a| p.outputs.contains(a))
                .cloned()
                .collect();
            let only = |v: &[String]| v.iter().filter(|a| !loops.contains(a)).cloned().collect();
            (only(&p.inputs), only(&p.outputs), loops)
        })
        .collect()
}

fn names(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| s.to_string()).collect()
}

#[test]
fn conflicts_of_a_level_go_to_the_higher_score() {
    // (a|b) does not fit at τ = 0.7, but (a|b,y) and (a,x|b) do. Both wire (a, b);
    // S((a,x|b)) = (6 + 2) / 2 beats S((a|b,y)) = (6 + 1) / 2.
    let log = names_log(&[("a b", 6), ("a y", 1), ("x b", 2)]);
    let config = EstMinerConfig {
        tau: 0.7,
        uniwired: true,
        // The selected (a,x|b) is implied by others afterwards; this is about the selection
        lp_implicit_places: false,
        ..Default::default()
    };
    let r = discover_est(&log, &config).unwrap();
    let wiring_ab: Vec<_> = split(&r)
        .into_iter()
        .filter(|(i, o, _)| i.contains(&"a".to_string()) && o.contains(&"b".to_string()))
        .collect();
    assert_eq!(wiring_ab.len(), 1, "{:?}", r.places);
    assert_eq!(
        (&wiring_ab[0].0, &wiring_ab[0].1),
        (&names(&["a", "x"]), &names(&["b"]))
    );
    assert!(r.stats.uniwired_pruned_subtrees > 0);
}

#[test]
fn places_get_the_self_loops_they_fit_with() {
    // b may occur between a and c: (a|c) becomes (a,b|b,c)
    let log = names_log(&[("a b c", 2), ("a c", 1)]);
    let config = EstMinerConfig {
        uniwired: true,
        ..Default::default()
    };
    let r = discover_est(&log, &config).unwrap();
    assert!(has_place(&r, &["a", "b"], &["b", "c"]), "{:?}", r.places);
    assert!(!has_place(&r, &["a"], &["c"]));
    assert!(replayable(&r, &["a", "b", "c"]) && replayable(&r, &["a", "c"]));
    assert!(!replayable(&r, &["a", "b"]));
}

/// Each activity has a self-loop in at most one place, and pairs of activities without
/// self-loops are wired at most once
fn assert_uniwired_up_to_self_loops(r: &EstResult) {
    let mut looped = HashSet::new();
    let mut wired = HashSet::new();
    for (i, o, loops) in split(r) {
        for a in &loops {
            assert!(
                looped.insert(a.clone()),
                "two self-loops on {a}: {:?}",
                r.places
            );
        }
        for a in &i {
            for b in &o {
                assert!(
                    wired.insert((a.clone(), b.clone())),
                    "{a}→{b}: {:?}",
                    r.places
                );
            }
        }
    }
}

#[test]
fn repair_example_is_uniwired_and_fits() {
    use crate::conformance::case_centric::alignments::{
        align_variants, compute_fitness, AlignmentOptions,
    };
    use crate::test_utils::get_test_data_path;
    use crate::{EventLog, Importable};
    let log =
        EventLog::import_from_path(get_test_data_path().join("xes").join("RepairExample.xes"))
            .unwrap();
    let proj = EventLogActivityProjection::from(&log);
    let full = discover_est(
        &proj,
        &EstMinerConfig {
            max_depth: Some(4),
            ..Default::default()
        },
    )
    .unwrap();
    let r = discover_est(
        &proj,
        &EstMinerConfig {
            max_depth: Some(4),
            uniwired: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert_uniwired_up_to_self_loops(&r);
    assert!(r.stats.candidates_evaluated < full.stats.candidates_evaluated);
    // τ = 1: every place fits every trace
    let alignments = align_variants(&r.net, &proj, &AlignmentOptions::default());
    let fitness = compute_fitness(&r.net, &alignments, &AlignmentOptions::default()).unwrap();
    assert!((fitness.log_fitness - 1.0).abs() < 1e-9, "{fitness:?}");
}

#[test]
fn noisy_runs_are_uniwired() {
    let log = noisy_log();
    for config in config_variants().into_iter().filter(|c| c.uniwired) {
        let r = discover_est(&log, &config).unwrap();
        assert_uniwired_up_to_self_loops(&r);
    }
}

#[test]
fn uniwired_requires_bfs() {
    let config = EstMinerConfig {
        uniwired: true,
        expansion: ExpansionStrategy::Dfs,
        ..Default::default()
    };
    assert!(matches!(
        discover_est(&noisy_log(), &config),
        Err(EstError::IncompatibleOptions(_))
    ));
}
