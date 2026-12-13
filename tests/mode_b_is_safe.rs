//! The claim the whole demo is built on: **mode B does not lose an
//! acknowledged write, no matter what you do to it.**
//!
//! Mode A has tests that prove it breaks. This file is the other half, and it
//! is the one that has to be right, because it is the half a stranger on the
//! internet is invited to disprove.
//!
//! The approach is deterministic simulation testing, the same technique
//! FoundationDB, TigerBeetle and AWS's Shuttle use: generate a random fault
//! schedule from a seed, run it, check the safety properties, and if anything
//! fails, print the seed. A failing seed is a complete, exact, replayable bug
//! report — and because the simulator is also what the browser runs, the
//! printed share link opens the same failure in the UI.
//!
//! ```text
//! cargo test                                    # quick sweep, every push
//! BMD_SEEDS=100000 cargo test --release \
//!     --test mode_b_is_safe -- --nocapture      # the real thing
//! ```

use break_the_database::cluster::{Fault, World, CLIENT, CLUSTER};
use break_the_database::kv::{Mode, Role};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;

/// Seeds to sweep. Small by default so `cargo test` stays fast; the number
/// that actually backs the claim is the one in CI's release job.
fn seeds() -> u64 {
    std::env::var("BMD_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(200)
}

/// Build a random fault schedule from `seed` and run it.
///
/// The generator lives in the library (`chaos`) rather than here, so that the
/// sweep, the `inspect` example and the browser all agree on what a given
/// seed means. A failing seed from CI has to open as the same run in the demo.
fn chaos(seed: u64, rounds: usize) -> World {
    break_the_database::chaos::run(Mode::Quorum, seed, rounds)
}

/// Print everything needed to reproduce a failure, including a link that
/// opens it in the browser demo.
fn report(label: &str, seed: u64, w: &World) -> String {
    let link = serde_json::to_string(&w.to_replay()).unwrap_or_default();
    format!(
        "\n{label} FAILED on seed {seed}\n\
         violations: {:#?}\n\
         replay payload (paste into Demo.fromReplay):\n{link}\n",
        w.violations()
    )
}

#[test]
fn mode_b_survives_random_chaos() {
    let n = seeds();
    let mut acked_total = 0u64;
    let mut unknown_total = 0u64;

    for seed in 0..n {
        let w = chaos(seed, 8);
        assert!(!w.broken(), "{}", report("random chaos", seed, &w));
        let s = w.snapshot();
        acked_total += s.stats.acked_writes;
        unknown_total += s.stats.unknown;
    }

    // A sweep where nothing was ever acknowledged would pass trivially and
    // prove nothing. Guard against the test quietly becoming a no-op.
    assert!(
        acked_total > n * 5,
        "only {acked_total} writes acknowledged across {n} seeds; the workload \
         is not exercising the cluster"
    );
    eprintln!(
        "mode B: {n} seeds, {acked_total} acknowledged writes, \
         {unknown_total} unknown outcomes, 0 violations"
    );
}

#[test]
fn killing_the_leader_loses_nothing() {
    // The scenario that breaks mode A in a few clicks, run against mode B
    // for every seed in the sweep.
    for seed in 0..seeds().min(120) {
        let mut w = World::new(Mode::Quorum, seed);
        w.run_steps(4_000);
        // Kill whoever is actually leading, not a fixed node id.
        let leader = w
            .snapshot()
            .nodes
            .iter()
            .find(|n| n.role == Role::Leader)
            .map(|n| n.id);
        if let Some(id) = leader {
            w.inject(Fault::Kill { node: id });
        }
        w.run_steps(30_000);
        w.quiesce_and_check(400_000);
        assert!(!w.broken(), "{}", report("kill the leader", seed, &w));
    }
}

#[test]
fn a_paused_leader_cannot_resurrect_old_data() {
    // The exact scenario that corrupts mode A: a leader frozen through an
    // election, then thawed. Mode A's backups take its stale orders because
    // there is no term to compare. Mode B's `if term < self.term` rejects
    // them, and this test is that line's reason to exist.
    for seed in 0..seeds().min(120) {
        let mut w = World::new(Mode::Quorum, seed);
        w.run_steps(4_000);
        let leader = w
            .snapshot()
            .nodes
            .iter()
            .find(|n| n.role == Role::Leader)
            .map(|n| n.id);
        if let Some(id) = leader {
            w.inject(Fault::Pause { node: id });
            w.run_steps(20_000);
            w.inject(Fault::Resume { node: id });
        }
        w.run_steps(20_000);
        w.quiesce_and_check(400_000);
        assert!(!w.broken(), "{}", report("zombie leader", seed, &w));
    }
}

#[test]
fn a_minority_stalls_but_never_lies() {
    // Cut the cluster 2 | 3 with the client on the minority side. The right
    // behaviour is to *stop answering*: the two-node side cannot reach a
    // majority, so it must not acknowledge anything. Timeouts are the
    // correct outcome, and the checker must not call them violations.
    for seed in 0..seeds().min(120) {
        let mut w = World::new(Mode::Quorum, seed);
        w.run_steps(4_000);
        let before = w.snapshot().stats.acked_writes;
        w.inject(Fault::Split { at: 1 });
        w.run_steps(40_000);
        let during = w.snapshot();

        assert!(!w.broken(), "{}", report("minority partition", seed, &w));
        assert!(
            during.client.timeouts > 0,
            "seed {seed}: the minority side should have timed out, not answered \
             (acked {} -> {})",
            before,
            during.stats.acked_writes
        );
    }
}

#[test]
fn progress_resumes_once_the_partition_heals() {
    // Safety without liveness is easy and useless: a database that answers
    // nothing is trivially correct. This is the other half.
    for seed in 0..seeds().min(60) {
        let mut w = World::new(Mode::Quorum, seed);
        w.run_steps(4_000);
        w.inject(Fault::Split { at: 1 });
        w.run_steps(30_000);
        let stalled = w.snapshot().stats.acked_writes;

        w.inject(Fault::HealAll);
        w.run_steps(60_000);
        let recovered = w.snapshot().stats.acked_writes;

        assert!(
            recovered > stalled,
            "seed {seed}: no progress after healing ({stalled} -> {recovered})"
        );
        assert!(!w.broken(), "{}", report("heal and resume", seed, &w));
    }
}

#[test]
fn never_two_leaders_in_the_same_term() {
    // The invariant underneath everything else. Two leaders in one term means
    // a majority voted twice, which means the vote bookkeeping is broken, and
    // every safety argument collapses from there.
    for seed in 0..seeds().min(60) {
        let mut w = World::new(Mode::Quorum, seed);
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        for _ in 0..40 {
            w.run_steps(rng.random_range(100..1_200));
            w.inject(match rng.random_range(0..5u32) {
                0 => Fault::Kill {
                    node: rng.random_range(0..CLUSTER),
                },
                1 => Fault::Revive {
                    node: rng.random_range(0..CLUSTER),
                },
                2 => Fault::Pause {
                    node: rng.random_range(0..CLUSTER),
                },
                3 => Fault::Resume {
                    node: rng.random_range(0..CLUSTER),
                },
                _ => Fault::Split {
                    at: rng.random_range(0..CLUSTER - 1),
                },
            });

            let s = w.snapshot();
            let mut leaders: Vec<(u64, usize)> = s
                .nodes
                .iter()
                .filter(|n| n.role == Role::Leader)
                .map(|n| (n.term, n.id))
                .collect();
            leaders.sort_unstable();
            for pair in leaders.windows(2) {
                assert_ne!(
                    pair[0].0, pair[1].0,
                    "seed {seed}: nodes {} and {} both lead term {}",
                    pair[0].1, pair[1].1, pair[0].0
                );
            }
        }
    }
}

#[test]
fn isolating_the_client_is_never_a_violation() {
    // Same sanity guard as mode A has. If the client cannot reach anybody,
    // nothing gets acknowledged, so there is nothing to lose.
    for seed in 0..seeds().min(60) {
        let mut w = World::new(Mode::Quorum, seed);
        w.run_steps(3_000);
        for n in 0..CLUSTER {
            w.inject(Fault::Cut { a: CLIENT, b: n });
        }
        w.run_steps(20_000);
        assert!(!w.broken(), "{}", report("client isolated", seed, &w));
    }
}
