//! Reproduce and dissect one seed from the chaos sweep.
//!
//! When the sweep says "FAILED on seed 89898", this is how you find out why:
//!
//! ```text
//! cargo run --release --example inspect -- 89898
//! cargo run --release --example inspect -- 89898 primary-backup
//! ```
//!
//! It prints the fault schedule, the state of every replica, the violations,
//! and the replay payload you can paste into the browser demo.

use break_the_database::chaos;
use break_the_database::kv::Mode;

fn main() {
    let mut args = std::env::args().skip(1);
    let seed: u64 = args
        .next()
        .and_then(|s| s.parse().ok())
        .expect("usage: inspect <seed> [quorum|primary-backup] [rounds]");
    let mode = match args.next().as_deref() {
        Some("primary-backup") | Some("a") => Mode::PrimaryBackup,
        _ => Mode::Quorum,
    };
    let rounds: usize = args.next().and_then(|s| s.parse().ok()).unwrap_or(8);

    println!("seed {seed}, mode {}, {rounds} rounds\n", mode.label());

    println!("schedule:");
    println!("  warm up {} steps", chaos::WARMUP);
    for (i, beat) in chaos::schedule(seed, rounds).iter().enumerate() {
        println!(
            "  {:>2}. {:?}, then {} steps",
            i + 1,
            beat.fault,
            beat.then_run
        );
    }

    let w = chaos::run(mode, seed, rounds);
    let s = w.snapshot();

    println!("\nafter settling, at t={}ms ({} steps):", s.now, s.steps);
    println!("  client was promised key {} = {:?}", s.key, s.should_be);
    println!("  node role         term    log  commit   value  state");
    for n in &s.nodes {
        let state = if n.crashed {
            "CRASHED"
        } else if n.paused {
            "paused"
        } else {
            "running"
        };
        let flag = match (n.value, s.should_be) {
            (v, p) if v == p => "",
            _ if n.crashed => "  (dead, not counted)",
            _ => "  <-- disagrees",
        };
        println!(
            "  {:<4} {:<10} {:>5} {:>6} {:>7} {:>7}  {}{}",
            n.id,
            format!("{:?}", n.role).to_lowercase(),
            n.term,
            n.log_len,
            n.commit,
            n.value.map(|v| v.to_string()).unwrap_or_else(|| "-".into()),
            state,
            flag
        );
    }

    println!(
        "\n  acked writes {} | acked reads {} | unknown {} | delivered {} | dropped {}",
        s.stats.acked_writes,
        s.stats.acked_reads,
        s.stats.unknown,
        s.stats.delivered,
        s.stats.dropped
    );
    println!("  live replicas: {}", w.live_count());

    if w.violations().is_empty() {
        println!("\nno violations.");
    } else {
        println!("\n{} VIOLATION(S):", w.violations().len());
        for v in w.violations() {
            println!("  [{:?}] t={}ms op={}", v.kind, v.at, v.op);
            println!("      {}", v.detail);
        }
    }

    println!(
        "\nreplay payload:\n{}",
        serde_json::to_string(&w.to_replay()).unwrap()
    );
}
