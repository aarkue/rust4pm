//! Discovers a Petri net with the eST-Miner.
//!
//! ```text
//! cargo run --release --example est_miner -- <event log> [tau] [max depth] [output.pnml]
//!     [--dfs] [--delta] [--etc] [--sequential]
//! ```
//!
//! `tau` defaults to `1.0` and the maximal depth (number of activities connected to a place) to
//! `4`. `--delta` enables sigmoid delta place selection, `--etc` ETC-precision guided
//! composition. `--sequential` turns off parallel evaluation, e.g., to compare runtimes.
use process_mining::core::event_data::case_centric::utils::activity_projection::EventLogActivityProjection;
use process_mining::discovery::case_centric::est_miner::{
    discover_est, EstMinerConfig, EtcComposerConfig, ExpansionStrategy, SigmoidDelta,
};
use process_mining::{EventLog, Exportable, Importable};
use std::env;
use std::error::Error;
use std::time::Instant;

const FLAGS: &[&str] = &["--dfs", "--delta", "--etc", "--sequential"];

fn main() -> Result<(), Box<dyn Error>> {
    let all: Vec<String> = env::args().collect();
    let set = |flag: &str| all.iter().any(|arg| arg == flag);
    if let Some(unknown) = all
        .iter()
        .find(|arg| arg.starts_with("--") && !FLAGS.contains(&arg.as_str()))
    {
        eprintln!("Unknown flag {unknown}. Known flags: {}", FLAGS.join(" "));
        std::process::exit(2);
    }
    let args: Vec<&String> = all.iter().filter(|arg| !arg.starts_with("--")).collect();
    if args.len() < 2 || args.len() > 5 {
        eprintln!(
            "Usage: {} <path_to_event_log> [tau] [max_depth] [output_pnml_path] {}",
            args[0],
            FLAGS.join(" ")
        );
        std::process::exit(1);
    }
    let tau: f64 = args.get(2).map_or(Ok(1.0), |s| s.parse())?;
    let max_depth: usize = args.get(3).map_or(Ok(4), |s| s.parse())?;

    let started = Instant::now();
    let log = EventLog::import_from_path(args[1])?;
    let projection = EventLogActivityProjection::from(&log);
    println!(
        "Loaded {} traces, {} variants, {} activities in {:.2?}",
        log.traces.len(),
        projection.traces.len(),
        projection.activities.len(),
        started.elapsed()
    );

    let config = EstMinerConfig {
        tau,
        max_depth: Some(max_depth),
        expansion: if set("--dfs") {
            ExpansionStrategy::Dfs
        } else {
            ExpansionStrategy::Bfs
        },
        delta: set("--delta").then(SigmoidDelta::default),
        etc: set("--etc").then(EtcComposerConfig::default),
        parallel: !set("--sequential"),
        ..Default::default()
    };
    let started = Instant::now();
    let result = discover_est(&projection, &config)?;
    println!("Discovered in {:.2?}", started.elapsed());
    println!("{:#?}", result.stats);
    for p in &result.places {
        println!("({} | {})", p.inputs.join(", "), p.outputs.join(", "));
    }
    if let Some(path) = args.get(4) {
        result.net.export_to_path(path)?;
        println!("Exported to {path}");
    }
    Ok(())
}
