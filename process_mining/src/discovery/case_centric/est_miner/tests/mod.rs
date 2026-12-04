//! Tests of the eST-Miner across components
//!
//! - the traversal visits every admissible fitting place (brute-force oracle),
//! - parallel and sequential runs give identical results,
//! - delta selection keeps its guarantees,
//! - implicit place removal never changes the language,
//! - examples from the papers.

use std::collections::{BTreeSet, HashSet};

use super::*;

mod specpp;
mod uniwired;
use crate::{
    core::event_data::case_centric::utils::activity_projection::{END_ACTIVITY, START_ACTIVITY},
    discovery::case_centric::est_miner::{
        act_set::{Act, ActSet},
        evaluation::{evaluate_place, fitness::seq_log},
        log::sequential::replay_sequence,
        place::Place,
        proposal::{
            interest::Interest,
            ordering::avg_foi_ranks,
            traversal::{run_bfs, run_dfs, Counters, SearchSettings},
            tree::{CandidateTree, TreeLimits},
        },
    },
};

/// Small xorshift generator, so the tests need no extra dependency
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// A random log over `n_acts` activities named `a`, `b`, ...
fn random_log(rng: &mut Rng, n_acts: usize) -> SequenceLog<2> {
    let names: Vec<String> = (0..n_acts)
        .map(|i| ((b'a' + i as u8) as char).to_string())
        .collect();
    let n_variants = 1 + rng.below(6) as usize;
    let variants: Vec<(String, u64)> = (0..n_variants)
        .map(|_| {
            let len = 1 + rng.below(6) as usize;
            let t: Vec<&str> = (0..len)
                .map(|_| names[rng.below(n_acts as u64) as usize].as_str())
                .collect();
            (t.join(" "), 1 + rng.below(5))
        })
        .collect();
    let refs: Vec<&str> = names.iter().map(|s| s.as_str()).collect();
    let vs: Vec<(&str, u64)> = variants.iter().map(|(t, w)| (t.as_str(), *w)).collect();
    // Only keep activities that occur
    let occurring: BTreeSet<&str> = vs.iter().flat_map(|(t, _)| t.split_whitespace()).collect();
    let refs: Vec<&str> = refs.into_iter().filter(|a| occurring.contains(a)).collect();
    seq_log(&refs, &vs)
}

/// All candidate places admitted by `limits` that are fitting
fn brute_force_fitting(log: &SequenceLog<2>, tau: f64, limits: TreeLimits) -> HashSet<Place<2>> {
    let n = log.num_activities() as Act;
    let all: Vec<Act> = (0..n).collect();
    let subsets = |exclude: Act| -> Vec<ActSet<2>> {
        let acts: Vec<Act> = all.iter().copied().filter(|a| *a != exclude).collect();
        (1u32..(1 << acts.len()))
            .map(|mask| {
                acts.iter()
                    .enumerate()
                    .filter(|(i, _)| mask & (1 << i) != 0)
                    .map(|(_, a)| *a)
                    .collect()
            })
            .collect()
    };
    let ins = subsets(log.end());
    let outs = subsets(log.start());
    let mut out = HashSet::new();
    for &i in &ins {
        for &o in &outs {
            let p = Place::new(i, o);
            if limits.admits(&p) && evaluate_place(log, &p, tau).fitting {
                out.insert(p);
            }
        }
    }
    out
}

fn traversal_fitting(
    log: &SequenceLog<2>,
    tau: f64,
    limits: TreeLimits,
    bfs: bool,
    parallel: bool,
    lambda: Option<f64>,
) -> (Vec<Place<2>>, u64) {
    let interest = lambda.map(|l| Interest::new(log, l));
    let tree = CandidateTree::new(avg_foi_ranks(log), log.start(), log.end(), limits, interest);
    let mut targets = Compositions::new([(Composition::new(Vec::new()), 0)]);
    let counters = Counters::default();
    let settings = SearchSettings {
        tau,
        parallel,
        deadline: None,
    };
    let ctl = Control::new();
    if bfs {
        run_bfs(log, &tree, &settings, &mut targets, &counters, &ctl).unwrap();
    } else {
        run_dfs(log, &tree, &settings, &mut targets, &counters, &ctl).unwrap();
    }
    let composition = targets.targets.pop().unwrap().composition;
    (
        composition.finish().into_iter().map(|c| c.place).collect(),
        counters
            .evaluated
            .load(std::sync::atomic::Ordering::Relaxed),
    )
}

#[test]
fn traversal_finds_exactly_the_fitting_places() {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let mut skipped_some = false;
    for round in 0..60 {
        let log = random_log(&mut rng, 2 + round % 3);
        for tau in [1.0, 0.8, 0.5] {
            for limits in [
                TreeLimits::NONE,
                TreeLimits {
                    max_depth: 3,
                    max_in: usize::MAX,
                    max_out: usize::MAX,
                },
                TreeLimits {
                    max_depth: 4,
                    max_in: 2,
                    max_out: 1,
                },
            ] {
                let expected = brute_force_fitting(&log, tau, limits);
                for bfs in [true, false] {
                    let (found, evaluated) = traversal_fitting(&log, tau, limits, bfs, false, None);
                    let found_set: HashSet<Place<2>> = found.iter().copied().collect();
                    assert_eq!(found.len(), found_set.len(), "duplicate proposals");
                    assert_eq!(found_set, expected, "round {round}, tau {tau}, bfs {bfs}");
                    let n = log.num_activities() as u32 - 1;
                    let all = ((1u64 << n) - 1).pow(2);
                    if limits == TreeLimits::NONE && evaluated < all {
                        skipped_some = true;
                    }
                }
            }
        }
    }
    assert!(skipped_some, "pruning never skipped a candidate");
}

#[test]
fn monotonicity_of_underfed_and_overfed() {
    let mut rng = Rng(42);
    for _ in 0..200 {
        let log = random_log(&mut rng, 4);
        let n = log.num_activities() as u64;
        let rand_set = |rng: &mut Rng| -> ActSet<2> {
            let s: ActSet<2> = (0..1 + rng.below(3)).map(|_| rng.below(n) as Act).collect();
            s
        };
        let tau = [1.0, 0.7, 0.4][rng.below(3) as usize];
        let p = Place::new(rand_set(&mut rng), rand_set(&mut rng));
        let a = rng.below(n) as Act;
        let e = evaluation::fitness::evaluate_place_exact(&log, &p, tau);
        if e.underfed {
            let more_out = Place::new(p.input, p.output.with(a));
            assert!(evaluation::fitness::evaluate_place_exact(&log, &more_out, tau).underfed);
        }
        if e.overfed {
            let more_in = Place::new(p.input.with(a), p.output);
            assert!(evaluation::fitness::evaluate_place_exact(&log, &more_in, tau).overfed);
        }
    }
}

#[test]
fn early_exit_keeps_the_decisions() {
    let mut rng = Rng(4242);
    for _ in 0..400 {
        let log = random_log(&mut rng, 4);
        let n = log.num_activities() as u64;
        let rand_set = |rng: &mut Rng| -> ActSet<2> {
            (0..1 + rng.below(3)).map(|_| rng.below(n) as Act).collect()
        };
        let tau = [1.0, 0.8, 0.5, 0.2][rng.below(4) as usize];
        let p = Place::new(rand_set(&mut rng), rand_set(&mut rng));
        let fast = evaluate_place(&log, &p, tau);
        let exact = evaluation::fitness::evaluate_place_exact(&log, &p, tau);
        assert_eq!(fast.fitting, exact.fitting);
        assert_eq!(fast.underfed, exact.underfed);
        // Overfed may only be missed where the tree does not use it (|O| > 1)
        assert!(!fast.overfed || exact.overfed);
        if p.output.len() == 1 {
            assert_eq!(fast.overfed, exact.overfed);
        }
        if exact.fitting {
            assert_eq!(fast, exact);
        }
    }
}

fn names_log(variants: &[(&str, u64)]) -> EventLogActivityProjection {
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

fn has_place(r: &EstResult, i: &[&str], o: &[&str]) -> bool {
    let norm = |v: &[&str]| -> Vec<String> {
        let mut v: Vec<String> = v
            .iter()
            .map(|s| match *s {
                "▶" => START_ACTIVITY.to_string(),
                "■" => END_ACTIVITY.to_string(),
                x => x.to_string(),
            })
            .collect();
        v.sort();
        v
    };
    r.places.contains(&DiscoveredPlace {
        inputs: norm(i),
        outputs: norm(o),
    })
}

/// Whether `trace` (without start and end) is replayable by the places of `r`
fn replayable(r: &EstResult, trace: &[&str]) -> bool {
    let mut names: Vec<String> = Vec::new();
    for p in &r.places {
        names.extend(p.inputs.iter().cloned());
        names.extend(p.outputs.iter().cloned());
    }
    names.extend(trace.iter().map(|s| s.to_string()));
    names.push(START_ACTIVITY.into());
    names.push(END_ACTIVITY.into());
    names.sort();
    names.dedup();
    let idx = |n: &str| names.iter().position(|x| x == n).unwrap() as Act;
    let mut seq = vec![idx(START_ACTIVITY)];
    seq.extend(trace.iter().map(|a| idx(a)));
    seq.push(idx(END_ACTIVITY));
    r.places.iter().all(|p| {
        // The widest sets, so the helper works for logs of any size
        let place = Place::<16>::new(
            p.inputs.iter().map(|a| idx(a)).collect(),
            p.outputs.iter().map(|a| idx(a)).collect(),
        );
        replay_sequence(&seq, &place).fitting()
    })
}

#[test]
fn rediscovers_long_term_dependencies() {
    // Basic paper, Fig. 7: (a|e) and (b|f) are in no directly-follows relation
    let log = names_log(&[("a c d e", 1), ("b c d f", 1)]);
    let r = discover_est(&log, &EstMinerConfig::default()).unwrap();
    assert!(has_place(&r, &["a"], &["e"]));
    assert!(has_place(&r, &["b"], &["f"]));
    assert!(replayable(&r, &["a", "c", "d", "e"]));
    assert!(!replayable(&r, &["a", "c", "d", "f"]));
    assert_eq!(r.stats.stop_reason, StopReason::Exhausted);
}

fn config_variants() -> Vec<EstMinerConfig> {
    let base = EstMinerConfig {
        max_depth: Some(4),
        ..Default::default()
    };
    vec![
        base.clone(),
        EstMinerConfig {
            uniwired: true,
            ..base.clone()
        },
        EstMinerConfig {
            tau: 0.7,
            uniwired: true,
            delta: Some(SigmoidDelta::default()),
            ..base.clone()
        },
        EstMinerConfig {
            tau: 0.8,
            uniwired: true,
            etc: Some(EtcComposerConfig::default()),
            ..base.clone()
        },
        EstMinerConfig {
            expansion: ExpansionStrategy::Dfs,
            ..base.clone()
        },
        EstMinerConfig {
            tau: 0.7,
            delta: Some(SigmoidDelta::default()),
            ..base.clone()
        },
        EstMinerConfig {
            tau: 0.8,
            etc: Some(EtcComposerConfig::default()),
            ..base.clone()
        },
        EstMinerConfig {
            tau: 0.7,
            expansion: ExpansionStrategy::Dfs,
            etc: Some(EtcComposerConfig::default()),
            implicit_places: ImplicitPlaceRemoval::Final,
            ..base.clone()
        },
        EstMinerConfig {
            tau: 0.6,
            delta: Some(SigmoidDelta {
                extra_depth: 3,
                queue_limit: Some(3),
                ..Default::default()
            }),
            etc: Some(EtcComposerConfig::default()),
            ..base
        },
    ]
}

fn noisy_log() -> EventLogActivityProjection {
    names_log(&[
        ("a b c d", 35),
        ("a b c e", 5),
        ("b a c d", 55),
        ("b a c e", 5),
        ("a c b d", 2),
        ("a b b c e", 1),
    ])
}

#[test]
fn parallel_and_sequential_runs_are_identical() {
    let log = noisy_log();
    for config in config_variants() {
        let seq = discover_est(
            &log,
            &EstMinerConfig {
                parallel: false,
                ..config.clone()
            },
        )
        .unwrap();
        for threads in [1, 2, 8] {
            let pool = rayon::ThreadPoolBuilder::new()
                .num_threads(threads)
                .build()
                .unwrap();
            let par = pool.install(|| discover_est(&log, &config).unwrap());
            assert_eq!(par.places, seq.places, "{config:?}");
            assert_eq!(
                serde_json::to_value(&par.net).unwrap(),
                serde_json::to_value(&seq.net).unwrap()
            );
            assert_eq!(par.stats.without_timings(), seq.stats.without_timings());
        }
    }
}

#[test]
fn shared_traversals_give_the_same_results_as_separate_runs() {
    use crate::test_utils::get_test_data_path;
    use crate::{EventLog, Importable};
    let repair =
        EventLog::import_from_path(get_test_data_path().join("xes").join("RepairExample.xes"))
            .unwrap();
    let base = EstMinerConfig {
        tau: 0.8,
        max_depth: Some(4),
        ..Default::default()
    };
    let delta = |delta: f64, extra_depth: usize| SigmoidDelta {
        delta,
        extra_depth,
        ..Default::default()
    };
    let mut configs = vec![base.clone()];
    for (d, extra) in [(0.05, 0), (0.1, 2), (0.2, 1)] {
        configs.push(EstMinerConfig {
            delta: Some(delta(d, extra)),
            ..base.clone()
        });
    }
    for rho in [1.0, 0.5, 0.3] {
        configs.push(EstMinerConfig {
            etc: Some(EtcComposerConfig { rho }),
            ..base.clone()
        });
    }
    configs.extend([
        EstMinerConfig {
            delta: Some(delta(0.1, 1)),
            etc: Some(EtcComposerConfig::default()),
            ..base.clone()
        },
        EstMinerConfig {
            implicit_places: ImplicitPlaceRemoval::None,
            merge_self_loop_places: false,
            ..base.clone()
        },
        EstMinerConfig {
            implicit_places: ImplicitPlaceRemoval::Final,
            ..base.clone()
        },
        // Uniwired runs traverse on their own, even with the same traversal parameters
        EstMinerConfig {
            uniwired: true,
            ..base.clone()
        },
        EstMinerConfig {
            uniwired: true,
            delta: Some(delta(0.1, 1)),
            ..base.clone()
        },
        // Another traversal
        EstMinerConfig {
            tau: 1.0,
            ..base.clone()
        },
        // Invalid
        EstMinerConfig {
            tau: 2.0,
            ..base.clone()
        },
        EstMinerConfig {
            expansion: ExpansionStrategy::Dfs,
            ..base.clone()
        },
        EstMinerConfig {
            expansion: ExpansionStrategy::Dfs,
            etc: Some(EtcComposerConfig { rho: 0.5 }),
            ..base.clone()
        },
        EstMinerConfig {
            max_activities: Some(4),
            ..base.clone()
        },
        EstMinerConfig {
            max_activities: Some(4),
            delta: Some(delta(0.1, 0)),
            ..base
        },
    ]);
    for log in [noisy_log(), EventLogActivityProjection::from(&repair)] {
        let shared = discover_est_many(&log, &configs);
        assert_eq!(shared.len(), configs.len());
        let mut reasons = HashSet::new();
        for (config, shared) in configs.iter().zip(shared) {
            match discover_est(&log, config) {
                Ok(separate) => {
                    let shared = shared.unwrap();
                    assert_eq!(shared.places, separate.places, "{config:?}");
                    assert_eq!(
                        serde_json::to_value(&shared.net).unwrap(),
                        serde_json::to_value(&separate.net).unwrap()
                    );
                    assert_eq!(
                        shared.stats.without_timings(),
                        separate.stats.without_timings(),
                        "{config:?}"
                    );
                    reasons.insert(format!("{:?}", separate.stats.stop_reason));
                }
                Err(e) => assert_eq!(shared.unwrap_err(), e),
            }
        }
        // Some compositions stopped early while others of their traversal went on
        assert!(reasons.contains("PrecisionReached") && reasons.contains("Exhausted"));
    }
}

#[test]
fn delta_guarantees_fitness_and_no_dead_transitions() {
    let log = noisy_log();
    let total: u64 = log.traces.iter().map(|(_, w)| w).sum();
    for tau in [0.3, 0.5, 0.7, 0.9] {
        for (delta, uniwired) in [0.0, 0.1, 0.25]
            .into_iter()
            .flat_map(|d| [(d, false), (d, true)])
        {
            let config = EstMinerConfig {
                tau,
                delta: Some(SigmoidDelta {
                    delta,
                    ..Default::default()
                }),
                uniwired,
                ..Default::default()
            };
            let r = discover_est(&log, &config).unwrap();
            let mut fitting = 0;
            let mut used: BTreeSet<String> = BTreeSet::new();
            for (t, w) in &log.traces {
                let names: Vec<&str> = t.iter().map(|a| log.activities[*a].as_str()).collect();
                if replayable(&r, &names) {
                    fitting += w;
                    used.extend(names.iter().map(|s| s.to_string()));
                }
            }
            assert!(
                fitting as f64 >= tau * total as f64 - 1e-9,
                "tau {tau}, delta {delta}, uniwired {uniwired}: {fitting}/{total}"
            );
            // Every remaining activity occurs in a replayable trace
            for a in &log.activities {
                assert_eq!(
                    used.contains(a),
                    !r.stats.removed_activities.contains(a),
                    "{a}"
                );
            }
        }
    }
}

#[test]
fn delta_requires_bfs() {
    let config = EstMinerConfig {
        expansion: ExpansionStrategy::Dfs,
        delta: Some(SigmoidDelta::default()),
        ..Default::default()
    };
    assert!(matches!(
        discover_est(&noisy_log(), &config),
        Err(EstError::IncompatibleOptions(_))
    ));
}

#[test]
fn implicit_place_removal_preserves_the_language() {
    let mut rng = Rng(7);
    for round in 0..25 {
        let n = 3 + round % 2;
        let log = random_log(&mut rng, n);
        let proj = names_log(
            &(0..log.num_variants())
                .map(|v| log.sequence(v).unwrap())
                .zip(log.weights())
                .map(|(t, w)| {
                    let names: Vec<&str> = t[1..t.len() - 1]
                        .iter()
                        .map(|a| log.activities()[*a as usize].as_str())
                        .collect();
                    (names.join(" "), *w)
                })
                .collect::<Vec<_>>()
                .iter()
                .map(|(t, w)| (t.as_str(), *w))
                .collect::<Vec<_>>(),
        );
        let acts = proj.activities.clone();
        for tau in [1.0, 0.6] {
            let mk = |ipr| EstMinerConfig {
                tau,
                max_depth: Some(4),
                implicit_places: ipr,
                merge_self_loop_places: false,
                ..Default::default()
            };
            let all = discover_est(&proj, &mk(ImplicitPlaceRemoval::None)).unwrap();
            for ipr in [
                ImplicitPlaceRemoval::Concurrent,
                ImplicitPlaceRemoval::Final,
            ] {
                let reduced = discover_est(&proj, &mk(ipr)).unwrap();
                assert!(reduced.places.len() <= all.places.len());
                // Compare on random words over the alphabet
                for _ in 0..600 {
                    let len = rng.below(8) as usize;
                    let w: Vec<&str> = (0..len)
                        .map(|_| acts[rng.below(acts.len() as u64) as usize].as_str())
                        .collect();
                    assert_eq!(
                        replayable(&all, &w),
                        replayable(&reduced, &w),
                        "round {round}, tau {tau}, {ipr:?}, word {w:?}"
                    );
                }
            }
        }
    }
}

#[cfg(feature = "est-lp")]
#[test]
fn lp_removes_implicit_places_the_pairwise_check_misses() {
    // The other places of the delta runs on the noisy log include implicit ones
    let log = noisy_log();
    let mut fewer = false;
    for tau in [0.5, 0.7] {
        let mk = |lp| EstMinerConfig {
            tau,
            delta: Some(SigmoidDelta::default()),
            lp_implicit_places: lp,
            ..Default::default()
        };
        let pairwise = discover_est(&log, &mk(false)).unwrap();
        let lp = discover_est(&log, &mk(true)).unwrap();
        assert!(lp.places.iter().all(|p| pairwise.places.contains(p)));
        fewer |= lp.places.len() < pairwise.places.len();
    }
    assert!(fewer);
}

#[cfg(not(feature = "est-lp"))]
#[test]
fn lp_implicit_places_need_the_feature() {
    let config = EstMinerConfig {
        lp_implicit_places: true,
        ..Default::default()
    };
    assert!(matches!(
        discover_est(&noisy_log(), &config),
        Err(EstError::IncompatibleOptions(_))
    ));
}

#[test]
fn etc_composer_reaches_precision_one_on_paper_example() {
    let log = names_log(&[("a c d", 13), ("b c e", 42)]);
    let config = EstMinerConfig {
        etc: Some(EtcComposerConfig { rho: 1.0 }),
        ..Default::default()
    };
    let r = discover_est(&log, &config).unwrap();
    assert_eq!(r.stats.stop_reason, StopReason::PrecisionReached);
    assert!((r.stats.precision.unwrap() - 1.0).abs() < 1e-12);
    assert!(has_place(&r, &["a"], &["d"]));
    assert!(has_place(&r, &["b"], &["e"]));
    assert!(replayable(&r, &["a", "c", "d"]));
    assert!(!replayable(&r, &["a", "c", "e"]));
}

#[test]
fn etc_precision_matches_escaping_edges_precision() {
    use crate::conformance::case_centric::precision::{
        escaping_edges_precision, EscapingEdgesOptions, LogPaths, TraceEnds,
    };
    let proj = noisy_log();
    let seq = SequenceLog::<2>::from_projection(&proj).unwrap();
    for rho in [0.5, 0.8, 1.0] {
        let config = EstMinerConfig {
            etc: Some(EtcComposerConfig { rho }),
            implicit_places: ImplicitPlaceRemoval::None,
            merge_self_loop_places: false,
            ..Default::default()
        };
        let r = run(&seq, &config, &Control::new(), true).unwrap();
        // The same log with explicit start and end activities
        let mut with_se = proj.clone();
        crate::core::event_data::case_centric::utils::activity_projection::add_start_end_acts_proj(
            &mut with_se,
        );
        let options = EscapingEdgesOptions {
            log_paths: LogPaths::ReplayUntilDeviation,
            trace_ends: TraceEnds::Ignore,
            ..Default::default()
        };
        let external = escaping_edges_precision(&r.net, &with_se, &options).unwrap();
        assert!(
            (external.precision - r.stats.precision.unwrap()).abs() < 1e-9,
            "rho {rho}: {} vs {}",
            external.precision,
            r.stats.precision.unwrap()
        );
    }
}

#[test]
fn time_limit_returns_post_processed_intermediate_result() {
    let config = EstMinerConfig {
        time_limit_ms: Some(0),
        ..Default::default()
    };
    let r = discover_est(&noisy_log(), &config).unwrap();
    assert_eq!(r.stats.stop_reason, StopReason::TimeLimit);
    assert_eq!(r.net.net.num_places() as u64, r.stats.final_places + 2);
}

#[test]
fn cancellation_is_an_error() {
    let flag = std::sync::atomic::AtomicBool::new(true);
    let ctl = Control::new().cancel_flag(&flag);
    assert_eq!(
        ctl.discover_est(&noisy_log(), &EstMinerConfig::default())
            .unwrap_err(),
        EstError::Cancelled
    );
}

#[test]
fn net_has_silent_start_and_end() {
    let r = discover_est(&noisy_log(), &EstMinerConfig::default()).unwrap();
    let net = &r.net;
    let silent: Vec<_> = net
        .net
        .transitions()
        .filter(|(_, t)| t.label.is_none())
        .collect();
    assert_eq!(silent.len(), 2);
    assert_eq!(net.initial_marking.iter().count(), 1);
    assert_eq!(net.final_marking.iter().count(), 1);
    let labels: BTreeSet<String> = net
        .net
        .transitions()
        .filter_map(|(_, t)| t.label.clone())
        .collect();
    assert_eq!(
        labels,
        ["a", "b", "c", "d", "e"]
            .iter()
            .map(|s| s.to_string())
            .collect()
    );
}

#[test]
fn self_loops_are_merged() {
    // b may repeat: places with and without the self-loop on b are merged
    let log = names_log(&[("a b c", 5), ("a b b c", 3), ("a b b b c", 1)]);
    let r = discover_est(&log, &EstMinerConfig::default()).unwrap();
    for p in &r.places {
        let key = |p: &DiscoveredPlace| -> (Vec<String>, Vec<String>) {
            let i: BTreeSet<String> = p.inputs.iter().cloned().collect();
            let o: BTreeSet<String> = p.outputs.iter().cloned().collect();
            (
                i.difference(&o).cloned().collect::<Vec<_>>(),
                o.difference(&i).cloned().collect::<Vec<_>>(),
            )
        };
        assert_eq!(
            r.places.iter().filter(|q| key(q) == key(p)).count(),
            1,
            "{:?}",
            r.places
        );
    }
    assert!(replayable(&r, &["a", "b", "b", "b", "b", "c"]));
    // Uniquely labeled transitions cannot force b at least once, but a must come first
    assert!(!replayable(&r, &["b", "c"]));
}

#[test]
fn repair_example_is_deterministic_and_fits() {
    use crate::conformance::case_centric::alignments::{
        align_variants, compute_fitness, AlignmentOptions,
    };
    use crate::test_utils::get_test_data_path;
    use crate::{EventLog, Importable};
    let log =
        EventLog::import_from_path(get_test_data_path().join("xes").join("RepairExample.xes"))
            .unwrap();
    let proj = EventLogActivityProjection::from(&log);
    let config = EstMinerConfig {
        max_depth: Some(4),
        ..Default::default()
    };
    let first = discover_est(&proj, &config).unwrap();
    for _ in 0..2 {
        let again = discover_est(&proj, &config).unwrap();
        assert_eq!(
            serde_json::to_value(&again.net).unwrap(),
            serde_json::to_value(&first.net).unwrap()
        );
    }
    let alignments = align_variants(&first.net, &proj, &AlignmentOptions::default());
    let fitness = compute_fitness(&first.net, &alignments, &AlignmentOptions::default()).unwrap();
    assert!((fitness.log_fitness - 1.0).abs() < 1e-9, "{fitness:?}");
}

#[cfg(feature = "bindings")]
#[test]
fn binding_is_registered_and_callable() {
    use crate::bindings::{call_resolved, get_fn_binding, AppState, RegistryItem};
    let state = AppState::default();
    let log = crate::event_log!(["a", "b", "d"], ["a", "c", "d"], ["a", "b", "c", "d"]);
    state.add("log", RegistryItem::EventLog(log));
    let call = |args: serde_json::Value| -> AcceptingPetriNet {
        let binding = get_fn_binding("process_mining::discover_est_net").unwrap();
        let out = call_resolved(binding, &args, &state).unwrap();
        serde_json::from_slice(&out).unwrap()
    };
    let default = call(serde_json::json!({ "log": "log" }));
    // a, b, c, d and the silent start and end
    assert_eq!(default.net.num_transitions(), 6);
    let noisy = call(serde_json::json!({
        "log": "log",
        "config": { "tau": 0.6, "max_depth": 3, "delta": { "delta": 0.2 } }
    }));
    assert!(noisy.net.num_places() >= 2);
}

mod partial_orders {
    use super::*;
    use crate::core::event_data::case_centric::utils::partial_orders::{
        Lpo, PartialOrderActivityProjection,
    };

    fn assert_same(a: &EstResult, b: &EstResult) {
        assert_eq!(a.places, b.places);
        assert_eq!(
            serde_json::to_value(&a.net).unwrap(),
            serde_json::to_value(&b.net).unwrap()
        );
        assert_eq!(a.stats.without_timings(), b.stats.without_timings());
    }

    #[test]
    fn chains_give_the_same_result_as_sequences() {
        let log = noisy_log();
        let lpos = PartialOrderActivityProjection::from_activity_projection(&log);
        for config in config_variants().into_iter().filter(|c| c.etc.is_none()) {
            let seq = discover_est(&log, &config).unwrap();
            let po = discover_est2(&lpos, &config).unwrap();
            assert_same(&seq, &po);
        }
    }

    #[test]
    fn repair_example_chains_give_the_same_result_as_sequences() {
        use crate::test_utils::get_test_data_path;
        use crate::{EventLog, Importable};
        let log =
            EventLog::import_from_path(get_test_data_path().join("xes").join("RepairExample.xes"))
                .unwrap();
        let proj = EventLogActivityProjection::from(&log);
        let lpos = PartialOrderActivityProjection::from_activity_projection(&proj);
        for tau in [1.0, 0.8] {
            let config = EstMinerConfig {
                tau,
                max_depth: Some(4),
                ..Default::default()
            };
            assert_same(
                &discover_est(&proj, &config).unwrap(),
                &discover_est2(&lpos, &config).unwrap(),
            );
        }
    }

    #[test]
    fn concurrency_does_not_induce_order() {
        // a and b concurrent between x and c, observed as a partial order
        let acts: Vec<String> = ["a", "b", "c", "x"].iter().map(|s| s.to_string()).collect();
        let lpo = Lpo::new(vec![3, 0, 1, 2], &[(0, 1), (0, 2), (1, 3), (2, 3)]).unwrap();
        let proj = PartialOrderActivityProjection::from_lpos(acts, vec![lpo; 5]);
        let r = discover_est2(&proj, &EstMinerConfig::default()).unwrap();
        assert!(has_place(&r, &["x"], &["a"]));
        assert!(has_place(&r, &["x"], &["b"]));
        assert!(has_place(&r, &["a"], &["c"]));
        assert!(has_place(&r, &["b"], &["c"]));
        // Both interleavings are possible in the net
        assert!(replayable(&r, &["x", "a", "b", "c"]));
        assert!(replayable(&r, &["x", "b", "a", "c"]));
        assert!(!replayable(&r, &["x", "a", "c"]));
        // A single observed interleaving as a sequence orders a before b
        let seq = names_log(&[("x a b c", 5)]);
        let r = discover_est(&seq, &EstMinerConfig::default()).unwrap();
        assert!(!replayable(&r, &["x", "b", "a", "c"]));
    }

    #[test]
    fn etc_is_rejected_for_partial_orders() {
        let lpos = PartialOrderActivityProjection::from_activity_projection(&noisy_log());
        let config = EstMinerConfig {
            etc: Some(EtcComposerConfig::default()),
            ..Default::default()
        };
        assert!(matches!(
            discover_est2(&lpos, &config),
            Err(EstError::IncompatibleOptions(_))
        ));
    }

    #[test]
    fn parallel_and_sequential_runs_are_identical() {
        let acts: Vec<String> = ["a", "b", "c", "d"].iter().map(|s| s.to_string()).collect();
        let lpos = vec![
            Lpo::new(vec![0, 1, 2, 3], &[(0, 1), (0, 2), (1, 3), (2, 3)]).unwrap(),
            Lpo::new(vec![0, 1, 2, 3], &[(0, 1), (1, 2), (2, 3)]).unwrap(),
            Lpo::new(vec![0, 2, 3], &[(0, 1), (1, 2)]).unwrap(),
        ];
        let proj = PartialOrderActivityProjection::from_lpos(acts, lpos);
        for config in config_variants().into_iter().filter(|c| c.etc.is_none()) {
            let seq = discover_est2(
                &proj,
                &EstMinerConfig {
                    parallel: false,
                    ..config.clone()
                },
            )
            .unwrap();
            let pool = rayon::ThreadPoolBuilder::new()
                .num_threads(4)
                .build()
                .unwrap();
            let par = pool.install(|| discover_est2(&proj, &config).unwrap());
            assert_same(&seq, &par);
        }
    }

    #[cfg(feature = "bindings")]
    #[test]
    fn binding_is_registered() {
        assert!(crate::bindings::get_fn_binding("process_mining::discover_est2_net").is_some());
    }
}

#[test]
fn classifier_entry_point_matches_projection() {
    use crate::core::event_data::case_centric::EventLogClassifier;
    use crate::test_utils::get_test_data_path;
    use crate::{EventLog, Importable};
    let log =
        EventLog::import_from_path(get_test_data_path().join("xes").join("RepairExample.xes"))
            .unwrap();
    let proj = EventLogActivityProjection::from(&log);
    let config = EstMinerConfig {
        max_depth: Some(3),
        tau: 0.8,
        ..Default::default()
    };
    let via_projection = discover_est(&proj, &config).unwrap();
    let via_log = discover_est_from_log(&log, &EventLogClassifier::default(), &config).unwrap();
    assert_eq!(via_log.places, via_projection.places);
    assert_eq!(
        serde_json::to_value(&via_log.net).unwrap(),
        serde_json::to_value(&via_projection.net).unwrap()
    );
    assert_eq!(
        via_log.stats.without_timings(),
        via_projection.stats.without_timings()
    );
    // Activity name and lifecycle transition: start and complete become separate activities
    let lifecycle = EventLogClassifier {
        name: "Activity+Lifecycle".to_string(),
        keys: vec![
            "concept:name".to_string(),
            "lifecycle:transition".to_string(),
        ],
    };
    let r = discover_est_from_log(&log, &lifecycle, &config).unwrap();
    let visible = |r: &EstResult| {
        r.net
            .net
            .transitions()
            .filter(|(_, t)| t.label.is_some())
            .count()
    };
    assert!(visible(&r) > visible(&via_projection));
    assert!(r
        .net
        .net
        .transitions()
        .filter_map(|(_, t)| t.label.as_deref())
        .all(|l| l.contains('+')));
}

#[test]
fn lambda_pruning_keeps_exactly_the_interesting_fitting_places() {
    let mut rng = Rng(0xA5A5_1234);
    for round in 0..40 {
        let log = random_log(&mut rng, 2 + round % 3);
        for tau in [1.0, 0.7] {
            for lambda in [0.0, 0.5, 1.0] {
                let interest = Interest::new(&log, lambda);
                let expected: HashSet<Place<2>> = brute_force_fitting(&log, tau, TreeLimits::NONE)
                    .into_iter()
                    .filter(|p| interest.place_score(p) >= lambda - 1e-12)
                    .collect();
                for bfs in [true, false] {
                    let (found, _) =
                        traversal_fitting(&log, tau, TreeLimits::NONE, bfs, false, Some(lambda));
                    let found: HashSet<Place<2>> = found.into_iter().collect();
                    assert_eq!(found, expected, "round {round}, tau {tau}, lambda {lambda}");
                }
            }
        }
    }
}

#[test]
fn lambda_zero_changes_nothing() {
    let log = noisy_log();
    for config in config_variants() {
        let plain = discover_est(&log, &config).unwrap();
        let with_lambda = discover_est(
            &log,
            &EstMinerConfig {
                lambda: Some(0.0),
                ..config.clone()
            },
        )
        .unwrap();
        assert_eq!(plain.places, with_lambda.places);
        assert_eq!(
            plain.stats.without_timings(),
            with_lambda.stats.without_timings()
        );
    }
}

#[test]
fn lambda_skips_unsupported_dependencies() {
    // Order paper, Sec. 5: (a,b|e,f) fits but a and f never occur together; with λ = 1 only
    // places backed by the eventually-follows relation remain
    let log = names_log(&[("a c d e", 5), ("b c d f", 5)]);
    let config = EstMinerConfig {
        implicit_places: ImplicitPlaceRemoval::None,
        merge_self_loop_places: false,
        ..Default::default()
    };
    let all = discover_est(&log, &config).unwrap();
    let pruned = discover_est(
        &log,
        &EstMinerConfig {
            lambda: Some(1.0),
            ..config
        },
    )
    .unwrap();
    assert!(has_place(&all, &["a", "b"], &["e", "f"]));
    assert!(!has_place(&pruned, &["a", "b"], &["e", "f"]));
    assert!(has_place(&pruned, &["a"], &["e"]));
    assert!(has_place(&pruned, &["b"], &["f"]));
    assert!(pruned.stats.interest_pruned_subtrees > 0);
    assert!(pruned.stats.candidates_visited < all.stats.candidates_visited);
}

#[test]
fn wider_activity_sets_give_identical_results() {
    use crate::core::event_data::case_centric::utils::activity_log::from_activity_projection;
    let proj = noisy_log();
    let (labels, activity_log) = from_activity_projection(&proj);
    let narrow = SequenceLog::<2>::from_activity_log(&labels, &activity_log).unwrap();
    let wide = SequenceLog::<8>::from_activity_log(&labels, &activity_log).unwrap();
    for config in config_variants() {
        let a = run(&narrow, &config, &Control::new(), false).unwrap();
        let b = run(&wide, &config, &Control::new(), false).unwrap();
        assert_eq!(a.places, b.places, "{config:?}");
        assert_eq!(
            serde_json::to_value(&a.net).unwrap(),
            serde_json::to_value(&b.net).unwrap()
        );
        assert_eq!(a.stats.without_timings(), b.stats.without_timings());
    }
}

#[test]
fn logs_with_many_activities_are_mined() {
    // 140 activities in two chains: needs the 256-bit sets
    let a: Vec<String> = (0..70).map(|i| format!("a{i:03}")).collect();
    let b: Vec<String> = (0..70).map(|i| format!("b{i:03}")).collect();
    let t1 = a.iter().chain(&b).cloned().collect::<Vec<_>>().join(" ");
    let t2 = b.iter().chain(&a).cloned().collect::<Vec<_>>().join(" ");
    let log = names_log(&[(t1.as_str(), 3), (t2.as_str(), 2)]);
    let config = EstMinerConfig {
        max_depth: Some(2),
        lambda: Some(1.0),
        // Every ordered pair within a chain fits; checking them pairwise for implicitness
        // would dominate this test
        implicit_places: ImplicitPlaceRemoval::None,
        ..Default::default()
    };
    let r = discover_est(&log, &config).unwrap();
    let visible = r
        .net
        .net
        .transitions()
        .filter(|(_, t)| t.label.is_some())
        .count();
    assert_eq!(visible, 140);
    assert!(has_place(&r, &["a000"], &["a001"]));
    let t1: Vec<&str> = t1.split(' ').collect();
    assert!(replayable(&r, &t1));
    let mut broken = t1.clone();
    broken.swap(0, 1);
    assert!(!replayable(&r, &broken));
    // More than the maximum is still an error
    let many: Vec<String> = (0..1100).map(|i| format!("x{i}")).collect();
    let huge = names_log(&[(many.join(" ").as_str(), 1)]);
    assert!(matches!(
        discover_est(&huge, &config),
        Err(EstError::TooManyActivities { .. })
    ));
}

#[test]
fn activity_filter_keeps_the_most_frequent_activities() {
    let log = noisy_log();
    let config = EstMinerConfig {
        max_activities: Some(3),
        ..Default::default()
    };
    let r = discover_est(&log, &config).unwrap();
    let labels: BTreeSet<String> = r
        .net
        .net
        .transitions()
        .filter_map(|(_, t)| t.label.clone())
        .collect();
    // a, b, c are in every trace; d and e are dropped
    assert_eq!(
        labels,
        ["a", "b", "c"].iter().map(|s| s.to_string()).collect()
    );
    assert_eq!(
        r.stats.filtered_activities,
        vec!["d".to_string(), "e".to_string()]
    );
    // Keeping all of them changes nothing
    let all = discover_est(
        &log,
        &EstMinerConfig {
            max_activities: Some(5),
            ..Default::default()
        },
    )
    .unwrap();
    let plain = discover_est(&log, &EstMinerConfig::default()).unwrap();
    assert_eq!(all.places, plain.places);
    assert!(all.stats.filtered_activities.is_empty());
}

#[test]
fn activity_filter_on_partial_orders_matches_sequences() {
    use crate::core::event_data::case_centric::utils::partial_orders::PartialOrderActivityProjection;
    let log = noisy_log();
    let lpos = PartialOrderActivityProjection::from_activity_projection(&log);
    for max in [2, 3, 4] {
        let config = EstMinerConfig {
            max_activities: Some(max),
            tau: 0.8,
            ..Default::default()
        };
        let seq = discover_est(&log, &config).unwrap();
        let po = discover_est2(&lpos, &config).unwrap();
        assert_eq!(seq.places, po.places, "max {max}");
        assert_eq!(seq.stats.filtered_activities, po.stats.filtered_activities);
    }
}
