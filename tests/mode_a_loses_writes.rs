//! Mode A is *supposed* to fail. These tests pin down the exact failure, so
//! that "async primary-backup loses acknowledged writes" stops being a thing
//! you read in a book and becomes a thing with a seed number.
//!
//! If one of these starts passing, mode A has accidentally become safe and
//! the demo has lost its point. That is why "it broke" is the assertion.

use break_the_database::cluster::{Fault, World, CLIENT};
use break_the_database::history::ViolationKind;
use break_the_database::kv::Mode;

/// Shrink a failing scenario down to a reportable seed, the way a fuzzer
/// would: find the first seed that breaks, and say which seed it was.
fn first_seed_that_breaks(
    seeds: impl IntoIterator<Item = u64>,
    scenario: impl Fn(&mut World),
) -> Option<(u64, Vec<ViolationKind>)> {
    for seed in seeds {
        let mut w = World::new(Mode::PrimaryBackup, seed);
        scenario(&mut w);
        if w.broken() {
            return Some((seed, w.violations().iter().map(|v| v.kind).collect()));
        }
    }
    None
}

#[test]
fn killing_the_primary_loses_an_acknowledged_write() {
    // The classic. The primary answers "saved" out of its own memory, then
    // dies before the write reaches anybody. A backup promotes itself and
    // serves a value from before the write.
    let found = first_seed_that_breaks(0..200, |w| {
        w.run_steps(4_000); // let some writes get acknowledged
        w.inject(Fault::Kill { node: 0 });
        w.run_steps(30_000); // failover, then reads against the new primary
        w.quiesce_and_check(400_000);
    });

    let (seed, kinds) = found.expect(
        "mode A should lose an acknowledged write when the primary is killed; \
         if this fails, mode A has become safe and the demo is pointless",
    );
    assert!(
        kinds.iter().any(|k| matches!(
            k,
            ViolationKind::LostAckedWrite
                | ViolationKind::StaleRead
                | ViolationKind::DivergedAfterHealing
        )),
        "seed {seed} broke, but in an unexpected way: {kinds:?}"
    );
    eprintln!("mode A loses data on seed {seed}: {kinds:?}");
}

#[test]
fn a_network_split_gives_two_primaries_and_a_stale_read() {
    // No node dies. The network splits 2/3, both halves conclude the primary
    // is gone, and both halves have a primary. The client is on the left of
    // the split, so it talks to a primary that has been cut off from the
    // majority and does not know it.
    let found = first_seed_that_breaks(0..200, |w| {
        w.run_steps(4_000);
        w.inject(Fault::Split { at: 1 });
        w.run_steps(30_000);
        w.quiesce_and_check(400_000);
    });
    let (seed, kinds) = found.expect("a split must produce split brain in mode A");
    eprintln!("mode A split brain on seed {seed}: {kinds:?}");
}

#[test]
fn a_paused_primary_comes_back_and_overwrites_newer_data() {
    // The nastiest of the three, and the one that gets a reaction in an
    // interview: nothing crashed and nothing was partitioned. Node 0 was
    // just *slow* — a long GC pause, a VM migration, a laptop lid closing.
    // Mode A's `Replicate` carries no term, so when node 0 wakes up it
    // overwrites the data the cluster agreed on while it was away.
    let found = first_seed_that_breaks(0..300, |w| {
        w.run_steps(4_000);
        w.inject(Fault::Pause { node: 0 });
        w.run_steps(20_000); // someone else takes over and takes writes
        w.inject(Fault::Resume { node: 0 });
        w.run_steps(20_000); // the zombie primary catches up and wins
        w.quiesce_and_check(400_000);
    });
    let (seed, kinds) = found.expect("a paused primary must corrupt mode A");
    eprintln!("mode A zombie primary on seed {seed}: {kinds:?}");
}

/// The zombie-primary scenario, as a named function so the seed search and
/// the replay run byte-identical click sequences. If the two could drift,
/// this test would be testing nothing.
///
/// It is this scenario rather than kill-the-primary because its failure shows
/// up in the *history* (a stale read the client actually saw). The
/// kill-the-primary failures are `DivergedAfterHealing`, which comes from
/// `quiesce_and_check` comparing replica stores — an assertion, not a fault,
/// so it is not part of a `Replay` and a rebuilt world would not carry it.
fn zombie_primary(w: &mut World) {
    w.run_steps(4_000);
    w.inject(Fault::Pause { node: 0 });
    w.run_steps(20_000);
    w.inject(Fault::Resume { node: 0 });
    w.run_steps(20_000);
}

#[test]
fn a_broken_run_is_reproducible_from_its_share_link() {
    // The property the whole demo rests on: a stranger's click sequence is a
    // bug report. Find a failure, serialise it, rebuild it, get the same
    // failure — not a similar one, the same one, with the same history.
    let (seed, _) =
        first_seed_that_breaks(0..300, zombie_primary).expect("need a failing run to replay");

    let mut original = World::new(Mode::PrimaryBackup, seed);
    zombie_primary(&mut original);
    assert!(original.broken());

    let link = serde_json::to_string(&original.to_replay()).unwrap();
    let replay: break_the_database::cluster::Replay = serde_json::from_str(&link).unwrap();
    let rebuilt = World::replay(&replay);

    assert_eq!(
        rebuilt.sim.observed, original.sim.observed,
        "the replay must produce the same history, or a shared link lies"
    );
    assert_eq!(rebuilt.violations(), original.violations());
    assert_eq!(rebuilt.sim.now, original.sim.now);
}

#[test]
fn partitioning_the_client_alone_is_not_a_database_bug() {
    // A guard against the checker being trigger-happy. If the *client* is
    // cut off from everyone, every operation times out and nothing is
    // acknowledged — so there is nothing to lose and no violation to report.
    // A checker that cries wolf here would ruin the demo's credibility.
    for seed in 0..40 {
        let mut w = World::new(Mode::PrimaryBackup, seed);
        w.run_steps(3_000);
        for n in 0..5 {
            w.inject(Fault::Cut { a: CLIENT, b: n });
        }
        w.run_steps(20_000);
        assert!(
            !w.broken(),
            "seed {seed}: isolating the client is not data loss: {:?}",
            w.violations()
        );
    }
}
