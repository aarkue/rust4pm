//! Scenarios of the `SPECpp` framework's tests (<https://github.com/leah-tgu/specpp>,
//! `test/Main.java` and `HardcodedTestInput`)
//!
//! The Java tests mostly print their results; here, they assert what the papers imply.

use super::*;
use crate::discovery::case_centric::est_miner::{
    implicit::{ImplicitnessChecker, PlaceIndex},
    postprocessing::{self_loops::SelfLoopMerge, Model, PostContext, PostProcessor},
    proposal::tree::NodeStatus,
};

fn place(log: &SequenceLog<2>, i: &[&str], o: &[&str]) -> Place<2> {
    let idx = |n: &&str| {
        let n = match *n {
            "▶" => START_ACTIVITY,
            "■" => END_ACTIVITY,
            x => x,
        };
        log.activities().iter().position(|a| a == n).unwrap() as Act
    };
    Place::new(i.iter().map(idx).collect(), o.iter().map(idx).collect())
}

/// All candidates of the unpruned tree, breadth-first
fn bfs_candidates(log: &SequenceLog<2>) -> Vec<Place<2>> {
    let tree = CandidateTree::new(
        avg_foi_ranks(log),
        log.start(),
        log.end(),
        TreeLimits::NONE,
        None,
    );
    let mut out = Vec::new();
    let mut frontier = tree.roots();
    while !frontier.is_empty() {
        let mut next = Vec::new();
        for n in &frontier {
            out.push(n.place);
            next.extend(tree.children(n, &NodeStatus::default()));
        }
        frontier = next;
    }
    out
}

/// `Main.tree`: breadth-first expansion over `▶, a, b, ■`
#[test]
fn tree_breadth_first_expansion() {
    let log = seq_log(&["a", "b"], &[("a b", 1)]);
    let places = bfs_candidates(&log);
    assert_eq!(places.len(), 49);
    assert_eq!(places.iter().collect::<HashSet<_>>().len(), 49);
    assert!(places.windows(2).all(|w| w[0].depth() <= w[1].depth()));
    assert!(places
        .iter()
        .all(|p| !p.input.contains(log.end()) && !p.output.contains(log.start())));
}

/// `Main.bigtree`: expanding the tree over 10 transitions never repeats a candidate
#[test]
fn big_tree_expansion_is_unique_and_complete() {
    let names = ["a", "b", "c", "d", "e", "f", "g", "h"];
    let log = seq_log(&names, &[("a b c d e f g h", 1)]);
    let places = bfs_candidates(&log);
    // 10 transitions: (2^9 - 1)^2 candidates
    assert_eq!(places.len(), 511 * 511);
    assert_eq!(places.iter().collect::<HashSet<_>>().len(), places.len());
}

/// `Main.selfLoopMerging`: `(a,b|b,c)` and `(a|c)` only differ in a self-loop, `(b|b,d)` does
/// not share their non-looping activities
#[test]
fn self_loop_merging() {
    let log = seq_log(&["a", "b", "c", "d"], &[("a b c", 1), ("b d", 1)]);
    let p1 = place(&log, &["a", "b"], &["b", "c"]);
    let p2 = place(&log, &["a"], &["c"]);
    let p3 = place(&log, &["b"], &["b", "d"]);
    let ctx = PostContext {
        log: &log,
        complete: false,
        limits: TreeLimits::NONE,
    };
    let merged = SelfLoopMerge.apply(
        Model {
            places: vec![p1, p2, p3],
            removed_activities: ActSet::EMPTY,
        },
        &ctx,
    );
    assert_eq!(merged.places, vec![p1, p3]);
}

/// `Main.impliciticity`
#[test]
fn implicitness_of_long_term_and_self_loop_places() {
    let log = seq_log(
        &["a", "b", "c", "d", "e"],
        &[("a b c d e", 2), ("a c b d e", 1), ("a c d b e", 3)],
    );
    let p1 = place(&log, &["a"], &["b"]);
    let p2 = place(&log, &["a"], &["c"]);
    let p3 = place(&log, &["b"], &["e"]);
    let p4 = place(&log, &["c"], &["d"]);
    let p5 = place(&log, &["d"], &["e"]);
    let p6 = place(&log, &["a", "b", "c", "d"], &["b", "c", "d", "e"]);
    let p7 = place(&log, &["a"], &["e"]);
    for p in [p1, p2, p3, p4, p5, p6, p7] {
        assert!(evaluate_place(&log, &p, 1.0).fitting, "{p:?}");
    }
    let mut checker = ImplicitnessChecker::new(&log, false);
    let model = PlaceIndex::new([p1, p2, p3, p4, p5]);
    for p in [p1, p2, p3, p4, p5] {
        assert!(!checker.is_implicit(&p, &model));
    }
    // (a|e) holds the tokens of (a|b) and (b|e) together
    assert!(checker.is_implicit(&p7, &model));
    // (a,b,c,d|b,c,d,e) is implicit as well, but showing it takes three places: (a|b) and
    // (b|e) explain its tokens and b, while c and d are restricted by (a|c), (c|d), (d|e). The
    // pairwise region criterion does not find that.
    assert!(!checker.is_implicit(&p6, &model));
    // Once (b,c,d|c,d,e)-like places are present, it is found: with (a|b) and the place
    // (b,c,d|c,d,e), whose consumers cover c, d and e
    let helper = place(&log, &["b", "c", "d"], &["c", "d", "e"]);
    assert!(checker.is_implicit(&p6, &PlaceIndex::new([p1, helper])));

    // (a,b|c,d) is not implied by (a|b): it would need a place with a negative arc
    let pprime = place(&log, &["a", "b"], &["c", "d"]);
    assert!(!checker.is_implicit(&pprime, &PlaceIndex::new([p1])));

    // (a,b|b,d) holds the same tokens as (a,b,c|b,c,d), which also restricts b and d
    let psmaller = place(&log, &["a", "b"], &["b", "d"]);
    let pbigger = place(&log, &["a", "b", "c"], &["b", "c", "d"]);
    assert!(checker.is_implicit(&psmaller, &PlaceIndex::new([pbigger])));
    assert!(!checker.is_implicit(&pbigger, &PlaceIndex::new([psmaller])));
}

/// The full miner on the same log removes the long-term place
#[test]
fn miner_removes_implicit_long_term_place() {
    let log = names_log(&[("a b c d e", 2), ("a c b d e", 1), ("a c d b e", 3)]);
    let r = discover_est(&log, &EstMinerConfig::default()).unwrap();
    assert!(!has_place(&r, &["a"], &["e"]));
    for t in [
        ["a", "b", "c", "d", "e"],
        ["a", "c", "b", "d", "e"],
        ["a", "c", "d", "b", "e"],
    ] {
        assert!(replayable(&r, &t));
    }
    assert!(!replayable(&r, &["a", "b", "d", "c", "e"]));
}

/// `HardcodedTestInput.setupLog`, including an empty trace
#[test]
fn hardcoded_test_input_log() {
    let traces: [&[&str]; 5] = [
        &["a", "a", "b", "c", "b", "c"],
        &["a", "b", "c", "b", "a", "c"],
        &[],
        &["a", "c"],
        &["b", "b"],
    ];
    let joined: Vec<String> = traces.iter().map(|t| t.join(" ")).collect();
    let log = names_log(&joined.iter().map(|t| (t.as_str(), 1)).collect::<Vec<_>>());
    for config in config_variants() {
        let r = discover_est(&log, &config).unwrap();
        if config.tau == 1.0 {
            for t in traces {
                assert!(replayable(&r, t), "{config:?}: {t:?}");
            }
        }
        let seq = discover_est(
            &log,
            &EstMinerConfig {
                parallel: false,
                ..config.clone()
            },
        )
        .unwrap();
        assert_eq!(r.places, seq.places);
    }
}
