//! Seeded fault schedules, for the sweep and for the "chaos" button.
//!
//! This lives in the library rather than in `tests/` so that exactly the same
//! schedule generator drives the 100,000-seed sweep, the `inspect` example
//! and (eventually) a button in the browser. A seed that fails in CI has to
//! open as the same run in the demo, and that is only true if there is one
//! implementation of "what seed 89898 means".

use crate::cluster::{Fault, World, CLUSTER};
use crate::kv::Mode;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;

/// One entry of a generated schedule: a fault and how many steps to run
/// afterwards before the next one.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Beat {
    pub fault: Fault,
    pub then_run: usize,
}

/// Steps to run before the first fault, so most runs spend most of their time
/// with a leader elected rather than leaderless.
pub const WARMUP: usize = 1_500;

/// Build a fault schedule from `seed`.
///
/// The RNG here is separate from the simulator's own but seeded from the same
/// number, so one `u64` names both the schedule *and* the network's
/// behaviour. That is what makes a failing seed a complete bug report.
pub fn schedule(seed: u64, rounds: usize) -> Vec<Beat> {
    let mut rng = ChaCha8Rng::seed_from_u64(seed ^ 0xC0FFEE_u64);
    (0..rounds)
        .map(|_| {
            let node = rng.random_range(0..CLUSTER);
            let other = rng.random_range(0..CLUSTER);
            let fault = match rng.random_range(0..10u32) {
                0 => Fault::Kill { node },
                1 => Fault::Revive { node },
                2 => Fault::Pause { node },
                3 => Fault::Resume { node },
                4 => Fault::Cut { a: node, b: other },
                5 => Fault::Reconnect { a: node, b: other },
                6 => Fault::Split {
                    at: rng.random_range(0..CLUSTER - 1),
                },
                7 => Fault::DropProb {
                    p: rng.random_range(0.0..0.5),
                },
                8 => Fault::SlowLinks {
                    extra_ms: rng.random_range(0..200),
                },
                _ => Fault::HealAll,
            };
            Beat {
                fault,
                then_run: rng.random_range(200..4_000),
            }
        })
        .collect()
}

/// Run a generated schedule, then settle the cluster and check it.
pub fn run(mode: Mode, seed: u64, rounds: usize) -> World {
    let mut w = World::new(mode, seed);
    w.run_steps(WARMUP);
    for beat in schedule(seed, rounds) {
        w.inject(beat.fault);
        w.run_steps(beat.then_run);
    }
    w.quiesce_and_check(400_000);
    w
}
