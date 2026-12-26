//! Runs the simulator from the command line.

use std::collections::BTreeSet;
use std::process::ExitCode;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use stepwell_sim::{COVERAGE, Config, Failure, Stats, run, shrink};

const USAGE: &str = "usage: stepwell-sim [--runs <count>] [--from <seed>] [--threads <count>]
       stepwell-sim --seed <seed>

  --runs     Number of runs (default 10000)
  --from     First seed (default 0)
  --threads  Runs at the same time (default: number of processors)
  --seed     Repeat one run and look for the smallest version that still fails";

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let (mut runs, mut from, mut seed) = (10_000, 0, None);
    let mut threads = std::thread::available_parallelism().map_or(1, |n| n.get() as u64);
    while let Some(flag) = args.next() {
        let Some(value) = args.next().and_then(|text| text.parse::<u64>().ok()) else {
            eprintln!("{USAGE}");
            return ExitCode::from(2);
        };
        match flag.as_str() {
            "--runs" => runs = value,
            "--from" => from = value,
            "--threads" => threads = value.max(1),
            "--seed" => seed = Some(value),
            _ => {
                eprintln!("{USAGE}");
                return ExitCode::from(2);
            }
        }
    }
    // Failures are reported with their seed, so the message of a panic adds nothing.
    std::panic::set_hook(Box::new(|_| {}));
    match seed {
        Some(seed) => repeat(seed),
        None => series(from, runs, threads),
    }
}

fn repeat(seed: u64) -> ExitCode {
    match run(&Config::from_seed(seed)) {
        Ok(stats) => {
            println!("seed {seed} passed: {stats:?}");
            ExitCode::SUCCESS
        }
        Err(failure) => {
            println!("{failure}");
            let smallest = shrink(&failure.config);
            if let Err(failure) = run(&smallest) {
                println!("smallest version that fails:\n{failure}");
            }
            ExitCode::FAILURE
        }
    }
}

fn series(from: u64, runs: u64, threads: u64) -> ExitCode {
    let started = Instant::now();
    let next = AtomicU64::new(from);
    let totals: Mutex<Stats> = Mutex::default();
    let failures: Mutex<Vec<Box<Failure>>> = Mutex::default();
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                let mut own = Stats::new();
                loop {
                    let seed = next.fetch_add(1, Ordering::Relaxed);
                    let failed = failures.lock().is_ok_and(|list| list.len() >= 5);
                    if seed >= from + runs || failed {
                        break;
                    }
                    match run(&Config::from_seed(seed)) {
                        Ok(stats) => add(&mut own, stats),
                        Err(failure) => {
                            if let Ok(mut list) = failures.lock() {
                                list.push(failure);
                            }
                        }
                    }
                }
                if let Ok(mut totals) = totals.lock() {
                    add(&mut totals, own);
                }
            });
        }
    });
    let (totals, failures) = (
        totals.into_inner().unwrap_or_default(),
        failures.into_inner().unwrap_or_default(),
    );
    for (what, count) in &totals {
        println!("{count:>12}  {what}");
    }
    for failure in &failures {
        let text = failure.to_string();
        let first: Vec<&str> = text.lines().take(6).collect();
        println!(
            "\n{}\nrepeat with --seed {}",
            first.join("\n"),
            failure.config.seed
        );
    }
    let seen: BTreeSet<&str> = totals.keys().map(String::as_str).collect();
    let missing: Vec<&&str> = COVERAGE
        .iter()
        .filter(|what| !seen.contains(**what))
        .collect();
    // A short series cannot reach everything.
    let is_covered = missing.is_empty() || runs < 2_000;
    if !missing.is_empty() {
        println!("\nnever happened: {missing:?}");
    }
    println!(
        "\n{runs} runs, {} failures, {:.1} s",
        failures.len(),
        started.elapsed().as_secs_f64()
    );
    if failures.is_empty() && is_covered {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn add(totals: &mut Stats, stats: Stats) {
    for (what, count) in stats {
        *totals.entry(what).or_default() += count;
    }
}
