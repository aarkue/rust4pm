//! Benchmark the eST-Miner, with and without parallel place evaluation
use criterion::{black_box, criterion_group, criterion_main, Criterion};
use process_mining::{
    core::event_data::case_centric::utils::activity_projection::log_to_activity_projection,
    discovery::case_centric::est_miner::{discover_est, EstMinerConfig, ExpansionStrategy},
    test_utils::get_test_data_path,
    EventLog, Importable,
};
use std::time::Duration;

fn bench_est_miner(c: &mut Criterion) {
    let log =
        EventLog::import_from_path(get_test_data_path().join("xes").join("RepairExample.xes"))
            .unwrap();
    let projection = log_to_activity_projection(&log);
    let mut group = c.benchmark_group("est_miner_repair");
    group.sample_size(10);
    group.measurement_time(Duration::from_secs(20));
    for (depth, tau) in [(4, 1.0), (4, 0.8), (5, 1.0), (5, 0.8)] {
        for expansion in [ExpansionStrategy::Bfs, ExpansionStrategy::Dfs] {
            for parallel in [false, true] {
                let config = EstMinerConfig {
                    tau,
                    max_depth: Some(depth),
                    expansion,
                    parallel,
                    ..Default::default()
                };
                let name = format!(
                    "d{depth}_tau{tau}_{expansion:?}_{}",
                    if parallel { "parallel" } else { "sequential" }
                );
                group.bench_function(name, |b| {
                    b.iter(|| black_box(discover_est(&projection, &config).unwrap()))
                });
            }
        }
    }
    group.finish();
}

criterion_group!(benches, bench_est_miner);
criterion_main!(benches);
