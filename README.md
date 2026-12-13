# Break The Database

**A five-node replicated key-value store that runs entirely in a browser tab.
Kill nodes, cut the network, freeze a leader mid-election — and try to make it
lose a write it already told the client was saved.**

🔗 **[Try to break it](https://sarthak-jain.github.io/break-the-database/)**

There are two replication modes. The first one loses your data in about four
clicks, and that is the fun part. The second one should be unbreakable:

```
mode B: 100,000 random fault schedules
        11,945,210 acknowledged writes
         2,435,843 operations with an unknown outcome
                 0 safety violations
```

If you do break the safe one, the page turns red, tells you exactly what went
wrong, and hands you a link that reproduces it precisely. That link is a
complete bug report.

---

## Contents

- [What you are looking at](#what-you-are-looking-at)
- [The two modes](#the-two-modes)
- [Architecture](#architecture)
  - [Layers](#layers)
  - [The determinism contract](#the-determinism-contract)
  - [The simulator](#the-simulator)
  - [Mode A: async primary-backup](#mode-a-async-primary-backup)
  - [Mode B: majority quorum with terms](#mode-b-majority-quorum-with-terms)
  - [The safety checker](#the-safety-checker)
  - [Replay links](#replay-links)
  - [The browser boundary](#the-browser-boundary)
- [What is tested, and how](#what-is-tested-and-how)
- [Bugs I found building this](#bugs-i-found-building-this)
- [Fights with the borrow checker](#fights-with-the-borrow-checker)
- [Building and running](#building-and-running)
- [Deliberately left out](#deliberately-left-out)
- [References](#references)

---

## What you are looking at

A client on the left issues one operation at a time — write the counter, read
it back — against five replicas on the right. Packets fly along the links.
The leader glows. Every replica shows the value it currently holds: green when
it agrees with what the client was promised, red when it does not.

Then you start breaking things. Kill a node. Freeze one, like a four-second
garbage-collection pause. Split the cluster two against three. Drop 30% of
packets. Add 80ms to every link.

A checker watches every operation the client completes. The moment the cluster
says something no single correct database could have said, the page goes red.

The entire thing — the five replicas, the client, the network, the clock, the
packet loss, the checker — is one deterministic Rust simulation compiled to
WebAssembly. **Nothing here talks to a server.** That is not a limitation, it
is the feature that makes a share link a reproducible bug report: the seed
plus your clicks *are* the run.

---

## The two modes

|                             | **Mode A** — async primary-backup | **Mode B** — majority quorum + terms |
|-----------------------------|-----------------------------------|--------------------------------------|
| Acknowledges a write        | the moment the primary has it in memory | after a majority has it in their log |
| Ships the data              | on the next heartbeat, up to 100ms later | immediately, and waits |
| Answers a read              | from whichever node believes it is primary | only through a committed log entry |
| Failover                    | heartbeat timeout, promote yourself | election with terms and a log-completeness check |
| Rejects a deposed leader    | **it cannot** — there is no term to compare | `if term < self.term { reject }` |
| Loses acknowledged writes   | **yes**, in about four clicks | it should not — that is the claim under test |

Mode A is not a straw man. It is approximately what you get from MySQL with
semi-synchronous replication switched off, from Redis with Sentinel in its
default configuration, and from any system whose failover is "the node that
stops hearing heartbeats takes over". It is fast, it is simple, and it loses
data. Three omissions do it, each marked in
[`src/replication/primary_backup.rs`](src/replication/primary_backup.rs):

1. **Acknowledge first, ship later.** The write lands in local memory, the
   client is told "saved", and the data is queued for the next heartbeat. The
   depth of that queue is the amount of acknowledged data that dies with the
   machine.
2. **No term on anything.** A primary that was deposed while frozen wakes up
   and keeps issuing writes, and backups have no way to tell that its orders
   are from the past.
3. **Failover on a timeout alone.** No vote, no quorum, no check that the
   promoting node has the most complete copy. Partition the cluster and both
   halves promote within half a second.

Here is the one that gets a reaction — and note that nothing crashed and
nothing was partitioned. Node 0 was merely *slow*:

```
t=0      node 0 is primary. Client writes counter=871. Node 0 stores it,
         answers "saved", and queues it for the next heartbeat.
t=12     You freeze node 0. (A long GC pause. A VM migration. A closed lid.)
t=412    Node 1 stops hearing heartbeats and promotes itself. Its newest
         value is 870: it never received 871.
t=430    Client reads the counter from node 1. Gets 870.
         ^ An acknowledged write just vanished, and no machine ever died.
```

---

## Architecture

### Layers

```
┌───────────────────────────────────────────────────────────────────┐
│  web/                 index.html · css/app.css · js/app.js        │
│                       canvas renderer, fault buttons, share links │
└────────────────────────────┬──────────────────────────────────────┘
                             │  demo.step(n) · demo.snapshot()
┌────────────────────────────▼──────────────────────────────────────┐
│  src/lib.rs           wasm-bindgen boundary — the ONLY browser-   │
│                       aware file in the crate                     │
├───────────────────────────────────────────────────────────────────┤
│  src/cluster.rs       World: 5 replicas + 1 client + 1 checker,   │
│                       the mode switch, faults, replay, snapshots  │
├──────────────────────────────┬────────────────────────────────────┤
│  src/client.rs               │  src/history.rs                    │
│  sequential workload,        │  the safety checker                │
│  records the history         │                                    │
├──────────────────────────────┴────────────────────────────────────┤
│  src/replication/     primary_backup.rs  (mode A)                 │
│                       quorum.rs          (mode B)                 │
├───────────────────────────────────────────────────────────────────┤
│  src/kv.rs            domain types and the wire format            │
├───────────────────────────────────────────────────────────────────┤
│  src/sim.rs           deterministic event-driven network          │
│                       simulator: virtual clock, event queue,      │
│                       seeded RNG, fault injection                 │
└───────────────────────────────────────────────────────────────────┘
```

| File | Lines | What it is |
|---|---:|---|
| [`src/sim.rs`](src/sim.rs) | 451 | Virtual clock, `BinaryHeap` event queue, seeded `ChaCha8Rng`, the `Node` trait, `Outbox`, `Faults`, `Trace` |
| [`src/kv.rs`](src/kv.rs) | 163 | `Term`, `Index`, `Entry`, `Command`, `Store`, the shared `Msg` enum, `Mode`, `Role`, `majority()` |
| [`src/history.rs`](src/history.rs) | 389 | History events and the `Checker`: lost acknowledged writes, stale reads, phantom values, divergence |
| [`src/client.rs`](src/client.rs) | 212 | Closed-loop sequential workload generator that also records the history |
| [`src/replication/primary_backup.rs`](src/replication/primary_backup.rs) | 277 | Mode A, with its three fatal omissions marked in comments |
| [`src/replication/quorum.rs`](src/replication/quorum.rs) | 677 | Mode B: Raft's safety core, with four lines marked `SAFETY` |
| [`src/cluster.rs`](src/cluster.rs) | 570 | `Peer`, `World`, `Fault`, `Click`, `Replay`, `Snapshot` |
| [`src/lib.rs`](src/lib.rs) | 138 | The `wasm_bindgen` handle JavaScript holds |
| [`tests/`](tests/) | 408 | Mode A must break; mode B must not |
| [`web/`](web/) | 1,155 | Canvas renderer, controls, share-link encoding |

Nothing below `src/lib.rs` knows a browser exists. No I/O, no threads, no
clock — which is why the same code runs a hundred thousand seeds under
`cargo test` and also inside a `requestAnimationFrame` loop in a tab.

### The determinism contract

One rule, and everything else follows from it:

> **Nothing in the simulation reads the real clock, spawns a thread, or uses
> an unseeded random number.**

Same seed plus same clicks produces a byte-identical run. Concretely:

- **Time** is a `u64` of virtual milliseconds that the simulator advances
  itself. Nothing calls `Instant::now()`.
- **Randomness** is one `ChaCha8Rng` seeded from the run seed — not
  `rand::rng()`, whose thread RNG is seeded from the OS. ChaCha8 is portable,
  so the same seed produces the same byte stream natively *and* on
  `wasm32-unknown-unknown`.
- **Election jitter** needs randomness per node, or two candidates split the
  vote forever. Each replica gets its own stream seeded from
  `seed ^ ((id + 1) << 32)`: random enough to break ties, reproducible
  because it is derived from the run seed.
- **Ties in the event queue** are broken by a monotonic `seq` counter.
  `BinaryHeap`'s order for equal keys is unspecified, so without `seq` two
  events at the same virtual millisecond could pop in either order.
- **Every map in node state is a `BTreeMap`**, never a `HashMap`. `HashMap`
  iteration order is randomised per process, and the moment that order leaks
  into behaviour, determinism is gone. This is the single most common way a
  "deterministic" simulator quietly stops being one.
- **`rand` is pulled in with `default-features = false`**, because its default
  features bring in `getrandom` for OS entropy, which does not build for
  `wasm32-unknown-unknown` at all. We never want OS randomness here anyway.

There is **no `Rc`, no `RefCell`, and no interior mutability anywhere in this
crate**. Ownership is a single chain — JS owns the `Demo`, which owns the
`World`, which owns the `Sim`, which owns `Vec<Peer>` — so it is close to
impossible to introduce shared mutable state by accident.

The contract is tested directly, in [`src/sim.rs`](src/sim.rs):
`same_seed_same_run`, `different_seed_different_run`,
`events_come_out_in_time_order`.

### The simulator

`Sim<N: Node>` is a priority queue of two kinds of event:

```rust
enum EventKind<M> {
    Deliver { from: NodeId, to: NodeId, msg: M },
    Tick(NodeId),
}
```

Nodes are state machines. No sockets, no threads, no clocks — the simulator
calls them, they update their own state and fill an outbox:

```rust
pub trait Node {
    type Msg;
    type Obs;
    fn on_message(&mut self, now: Time, from: NodeId, msg: Self::Msg,
                  out: &mut Outbox<Self::Msg, Self::Obs>);
    fn on_tick(&mut self, now: Time, out: &mut Outbox<Self::Msg, Self::Obs>);
}
```

Associated types rather than generic parameters, so `Sim<N>` carries exactly
one type parameter at every use site instead of three.

Faults are just fields the scheduler checks on the way past:

```rust
pub struct Faults {
    pub crashed: HashSet<NodeId>,        // stopped and unreachable
    pub paused: HashSet<NodeId>,         // frozen, but the kernel still buffers
    pub cut: HashSet<(NodeId, NodeId)>,  // directed link a -> b is down
    pub drop_prob: f64,
    pub extra_delay: Time,
}
```

**Crashed and paused are genuinely different, and the difference is the most
interesting thing in the file.** A crashed node is unreachable and executes
nothing; its durable log survives, because that is what a process restart on
the same disk looks like. A paused node's packets do *not* vanish — they pile
up in its socket buffer and all arrive at once when it thaws. That is what a
long GC pause or a VM migration looks like, and it is the fault that breaks
mode A without anything actually failing.

The client is a `Node` too, sitting at index 5, so partitioning the client
away from the cluster is just another link cut rather than a special case.

### Mode A: async primary-backup

Node 0 starts as primary. Nothing elected it; it was configured. The primary
applies a write locally, answers the client, and pushes the write onto an
`unreplicated` queue that drains on the next heartbeat. Backups redirect
clients to whoever they last heard from. A backup that has not heard a
heartbeat for 400ms promotes itself — no vote, no quorum, no log comparison.
When two primaries notice each other the lower id wins, which heals split
brain *eventually*, long after both halves have acknowledged writes.

### Mode B: majority quorum with terms

Raft's safety core, and nothing else. Four lines carry the entire argument.
Each is marked `SAFETY` in
[`src/replication/quorum.rs`](src/replication/quorum.rs), and each one,
deleted, produces a *different* data-loss bug that the seed sweep finds.

**1. Reject anything from an older term.**

```rust
if term < self.term {
    out.send(from, Msg::AppendNo { term: self.term, log_end: self.last_index() });
    return;
}
```

A message from an older term comes from a leader that has been deposed and has
not noticed — a node that was frozen through an election, say. Accepting it is
how split-brain writes get in. This is the one line mode A has no way to
write, because mode A has no terms.

**2. Only vote for a candidate whose log is at least as complete.**

```rust
let granted = free_vote && !self.log_is_behind(last_term, last_index);
```

Lexicographic on `(term, index)` — term first, which is the part people get
wrong. Together with rule 3 this is Raft's leader completeness property: a
node missing a committed entry can never win an election, so a committed entry
can never be rolled back.

**3. Commit only on a majority, and only in the current term.**

```rust
if stored >= self.majority() && self.term_at(n) == self.term {
    new_commit = n;
}
```

The first condition is quorum intersection: any two majorities of the same
cluster share at least one member, so a future leader's voters always include
someone holding this entry. The second is Raft's figure-8 rule, and it is the
subtle one — an entry replicated to a majority is *still not safe* if it was
created in an older term, because a leader from a later term can overwrite it.
Only committing current-term entries, and carrying older ones over through a
no-op, closes that hole.

**4. Answer the client only from a committed, current-term entry.**

```rust
let mine = self.is_leader() && entry.term == self.term;
```

A follower applying the same entry must stay silent. A new leader must not
answer for its predecessor's requests, because it has no idea whether the old
leader already replied.

Reads go through the log as ordinary entries. That is slower than Raft's
read-index or a leader lease, but it is linearizable by construction: a leader
that has been deposed cannot commit anything, so it cannot answer. **That is
precisely why mode B has no stale reads and mode A is full of them.**

A new leader appends a no-op entry on election, so that entries from previous
terms can be committed safely under the current term.

### The safety checker

[`src/history.rs`](src/history.rs) answers one question: *did the cluster ever
tell the client something that no correct single-node database could have
said?* It reports four kinds of violation:

| Kind | Meaning |
|---|---|
| `LostAckedWrite` | A write was acknowledged, then a read did not see it, and no later write explains the value that came back. |
| `StaleRead` | A read returned an older value than the last acknowledged write. Usually a deposed primary still answering. |
| `PhantomValue` | A read returned a value nobody ever wrote. The log diverged rather than merely lagged. |
| `DivergedAfterHealing` | After the network healed and the cluster went quiet, a surviving replica still disagreed with what the client was promised. Catches a loss even if nobody ever read it back. |

It gets to be far simpler than a general linearizability checker (Porcupine,
Knossos) for one reason: **the client is sequential**, with a single operation
outstanding. A sequential history over a register has exactly one candidate
linearization — the order the client issued things in — so there is no search,
no exponential blow-up, and the check is O(n). Concurrent clients would need
the real algorithm; that is a stretch goal, not a pretence.

The one piece of genuine subtlety is that **a timeout is not a failure.** When
a write times out it may still be sitting in a queue, and may be applied
later — possibly *after* operations the client issued afterwards. So a
timed-out value joins a per-key `maybe` set and stays there for the rest of
the run. That makes the checker **sound** (it never reports a violation that
is not one) at the cost of being slightly weak. When the output is a red
banner shown to strangers, soundness is the side to err on.

Two further places where being honest mattered more than being dramatic:

- **"Settle & check" leaves dead nodes dead.** Reviving them would let mode
  A's zombie primary re-replicate the very write we caught it losing.
- **The convergence check only runs while a majority is alive.** Below that,
  the survivors cannot elect a leader, so nobody has the authority to tell
  them about a committed entry — and one of them legitimately will not have
  it. A five-node quorum promises to survive two failures, not three, and a
  check that demands more is testing a claim nobody made. Mode A gets no free
  pass from this: killing one primary leaves four of five running.

### Replay links

A run is fully described by `(seed, mode, clicks, steps)`. That structure is
JSON, base64url-encoded into the URL fragment, and rebuilt by
`World::replay()`.

The subtle part is what a click is timestamped *with*:

```rust
pub struct Click {
    pub step: u64,   // <- this
    pub at: Time,    // display only
    pub fault: Fault,
}
```

Keying on **step count**, not the virtual clock. Many events share a single
virtual millisecond, so "inject once `now >= at`" fires on a different event
than the original did, and from there the two runs diverge completely. The
first version did exactly that and produced replays that were *plausible* but
not the run the reporter saw — the worst possible failure mode for a
bug-report link. `a_broken_run_is_reproducible_from_its_share_link` now
asserts the full history matches, event for event.

### The browser boundary

[`src/lib.rs`](src/lib.rs) is the only file that knows about JavaScript:

```rust
#[wasm_bindgen]
impl Demo {
    #[wasm_bindgen(constructor)]
    pub fn new(seed: u32, quorum_mode: bool) -> Demo { /* ... */ }
    pub fn step(&mut self, n: usize) -> usize { /* ... */ }
    pub fn snapshot(&self) -> Result<JsValue, JsError> { /* ... */ }
    pub fn kill(&mut self, node: usize) { /* ... */ }
    // ...
}
```

`u32` for the seed rather than `u64`, because `wasm-bindgen` maps `u64` to a
JS `BigInt`, which is awkward to put in a URL. Widened internally.

`step(n)` takes a step budget rather than running one event, so the speed
slider changes *simulation speed* and not frame rate:

```js
function frame() {
  demo.step(stepsPerFrame);
  render(demo.snapshot());
  requestAnimationFrame(frame);
}
```

`snapshot()` returns everything the UI needs for one frame: per-replica role,
term, log length, commit index and value; the client's state; counters; the
violation list; and the last 64 network events for the packet animation.

The bundle is **216 KB of WebAssembly**, with no runtime and no garbage
collector to ship.

> **No server-sent events, and no server.** The whole cluster runs in the tab,
> so there is nothing to stream from. SSE would cost the free static hosting,
> the determinism, and the replay links, in exchange for nothing at all.

---

## What is tested, and how

**40 tests.** `cargo test` runs them all in about seven seconds.

```
src/sim.rs                   determinism, event ordering, cut links,
                             paused nodes buffering then catching up
src/kv.rs                    majority arithmetic, quorum intersection
src/history.rs               all four violation kinds, plus the awkward
                             "a timed-out write may land later" case
src/replication/*            ack ordering, the replication-lag window,
                             term rejection, one-vote-per-term, duplicate
                             appends, Raft's figure-8
src/cluster.rs               both modes make progress, replay fidelity,
                             snapshot JSON shape
tests/mode_a_loses_writes.rs mode A MUST break — 5 scenarios
tests/mode_b_is_safe.rs      mode B MUST NOT — 7 scenarios + the sweep
```

Mode A's tests assert that it *fails*, and print the seed it failed on:

```
mode A loses data on seed 1:       [DivergedAfterHealing, DivergedAfterHealing]
mode A split brain on seed 1:      [DivergedAfterHealing x3]
mode A zombie primary on seed 0:   [StaleRead]
```

If one of those ever starts passing, mode A has accidentally become safe and
the demo has lost its point — which is why "it broke" is the assertion.

Mode B gets the opposite treatment: a seeded chaos generator builds a random
fault schedule, runs it, settles the cluster and checks every safety property.

```bash
cargo test                                  # 200 seeds, every push
BMD_SEEDS=100000 cargo test --release \
    --test mode_b_is_safe -- --nocapture    # the number that backs the claim
```

The full run, on one laptop core under WSL2:

```
mode B: 100000 seeds, 11945210 acknowledged writes,
        2435843 unknown outcomes, 0 violations
test result: ok. 7 passed; 0 failed. finished in 338.24s
```

On failure it prints the seed *and* the replay payload, so a sweep failure
opens directly in the browser demo as the exact run that broke. That is not
hypothetical — the sweep caught seed 89898 on its first full run, and
`cargo run --release --example inspect -- 89898` printed the schedule, every
replica's term and log, and the violation in one screen:

```
  node role         term    log  commit   value  state
  0    leader          1     56      53      43  CRASHED
  1    follower       81     56      53      43  running
  2    follower       82     28      28      21  running  <-- disagrees
  3    candidate      53     53      53      43  CRASHED
  4    candidate      82     53      53      43  running
```

Two candidates and no leader: the cluster was still mid-election, so of
course node 2 had not been caught up yet. That was a bug in the *settle
detector*, not the protocol — see below.

Two guards stop the suite from quietly becoming a no-op:

- the sweep asserts a minimum number of acknowledged writes, so a workload
  that stopped exercising the cluster fails rather than passing trivially;
- `progress_resumes_once_the_partition_heals` checks liveness, because safety
  without liveness is easy and useless — a database that answers nothing is
  trivially correct.

CI runs `cargo fmt --check`, `cargo clippy -D warnings`, the full test suite,
a 10,000-seed release sweep, and `cargo check --target
wasm32-unknown-unknown`, so the browser bundle cannot silently stop compiling.

---

## Bugs I found building this

Kept as I went, because in interviews the bug story is the part people
remember. All five were found by tests, and **three were in the checker
rather than in either protocol** — which is its own lesson about what
"verified" means.

**1. The share link reproduced a different run.**
Faults were replayed when the virtual clock passed the recorded time. But many
events share one virtual millisecond, so injection landed on a different event
and everything after it diverged. Replays looked plausible and were wrong.
Fixed by keying on step count. *A bug-report link that lies is worse than no
link.*

**2. The checker reported four violations against a perfectly healthy
cluster.** `quiesce_and_check` settled for a fixed amount of virtual time and
then compared replicas. But a follower learns a new commit index on the
leader's *next* heartbeat, so for a few milliseconds after every single
acknowledged write the followers are legitimately one entry behind. Fixed by
waiting for the replica states to stop *changing*, rather than for a clock to
run out.

**3. "Heal everything" was hiding real data loss.** Settling healed every
fault, including reviving the crashed primary. In mode A a crash preserves the
log, so the zombie came back, re-replicated the write it had been holding, and
the check passed on a cluster that had genuinely lost data mid-run. Fixed by
repairing the network and ending pauses, but leaving dead nodes dead.

**4. Mode A was accidentally safe.** The primary acknowledged the client and
shipped to the backups on the same line, so the replication messages were
already in flight before any "kill" could land. Killing the primary lost
nothing across 200 seeds. The window only exists because real async
replication ships *later* — so writes now queue and drain on the heartbeat.
**Modelling the timing wrong made a broken protocol look correct**, which is
exactly the mistake that puts a system like this into production.

**5. The settle detector stopped in the middle of an election.** Found by the
first full 100,000-seed sweep, at seed 89898. Settling waited for replica
state to stop *changing* — but a cluster in an election storm also has
unchanging state, because nothing commits without a leader. Node 4 was stuck
as a candidate on a short log while node 1 held the complete one, and the
detector called it settled before the handover finished, reporting a loss
that had not happened. Fixed by also requiring that the replicas agree, or
that no live candidate is still trying. *A quiet system and a finished system
are not the same thing.*

And one that turned out to be the *specification's* fault rather than the
code's: seed 47 kills three of five nodes, and the two survivors disagree.
That is not data loss. A five-node quorum promises to survive two failures,
and a surviving minority cannot elect a leader to learn the commit from. The
check was wrong, not the protocol.

## Fights with the borrow checker

Two, both instructive, both ending in better designs than I started with.

**Nodes cannot hold `&mut Sim`.** The simulator owns the nodes in a `Vec<N>`,
so handing node 3 a `&mut Sim` while holding `&mut self.nodes[3]` is two
mutable borrows of the same data. The fix is the `Outbox`: a node returns
*what it wants to happen* and the simulator applies it afterwards. This is
better than what I would have written in a language that allowed the obvious
thing — nodes became pure state machines with no access to global state, which
is why every one of them is unit-testable in three lines with no simulator at
all.

**A closure capturing `self.id` borrows all of `self`.**

```rust
// E0502: the closure holds an immutable borrow of *self for the whole loop,
// and send_append needs &mut self inside it.
for peer in (0..self.cluster).filter(|&p| p != self.id) {
    self.send_append(peer, out);
}

// Copy the two usizes out first; the borrow ends before the body runs.
let (me, n) = (self.id, self.cluster);
for peer in (0..n).filter(|&p| p != me) {
    self.send_append(peer, out);
}
```

The general rule both cases teach: *take the data you need out of the thing
you are about to mutate.*

---

## Building and running

```bash
# Native tests — no wasm toolchain needed
cargo test

# The browser bundle
rustup target add wasm32-unknown-unknown
curl https://rustwasm.github.io/wasm-pack/installer/init.sh -sSf | sh
./build-wasm.sh

# Serve it. A plain file:// open will NOT work: ES modules and
# WebAssembly.instantiateStreaming both need a real http origin.
python3 -m http.server 8731 --directory web
# http://localhost:8731/
```

### On Windows, build inside WSL

Two reasons, and the first one is a hard block:

1. **Smart App Control blocks the native Windows build.** Freshly compiled,
   unsigned `build.rs` executables are not "reputable", so they never run:
   `could not execute process ... An Application Control policy has blocked
   this file. (os error 4551)`. It stops `cargo build` and `cargo install`
   alike. Turning Smart App Control off is a one-way change Windows cannot
   undo, so the sane move is to build somewhere it does not apply.
2. Projects 2 and 3 in this series need FUSE and Docker, so Linux is where
   this work lives anyway.

```bash
wsl -d Ubuntu-24.04
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
curl https://rustwasm.github.io/wasm-pack/installer/init.sh -sSf | sh

cd '/mnt/c/path/to/break-the-database'
CARGO_TARGET_DIR=~/bmd-target cargo test
```

`CARGO_TARGET_DIR` pointing inside the distro is not optional in practice:
building into `/mnt/c` crosses the 9p filesystem boundary on every file
operation and turns a 15-second build into minutes.

### Why `web/pkg/` is committed

GitHub Pages serves static files and never runs a build, so the generated
`.wasm` and its JS glue have to be in the repository. `wasm-pack` writes a
`web/pkg/.gitignore` containing `*` on every build; `build-wasm.sh` deletes
it. If the live demo 404s on the `.wasm`, that file came back.

The Pages workflow rebuilds the bundle from source anyway, so the live demo
always matches the commit it was built from. The committed copy is a fallback
for when that workflow is disabled.

---

## Deliberately left out

Being explicit about this, because a reader should be able to tell the
difference between a decision and an oversight.

| Not here | Why |
|---|---|
| Log compaction and snapshots | Pure engineering, no bearing on the safety claim. |
| Membership changes (joint consensus) | The genuinely hard part of Raft, and a separate project. |
| Pre-vote, leader leases, read-index | Liveness and latency optimisations. Reads go through the log instead: slower, and linearizable by construction. |
| Batching and pipelining | One entry per round trip keeps the animation readable. |
| Concurrent clients | A sequential client is what makes the checker exact and O(n) rather than an exponential search. |
| Real disk and real `fsync` | A separate project — a filesystem that lies about `fsync`. |
| Byzantine faults | Crash-stop and network faults only. |

---

## References

- Ongaro and Ousterhout, *In Search of an Understandable Consensus Algorithm*
  (Raft, USENIX ATC 2014) — terms, the log-completeness vote check, and
  figure 8.
- Kleppmann, *Designing Data-Intensive Applications*, chapters 5, 8 and 9; and
  *How to do distributed locking* (2016).
- Jepsen analyses, Kyle Kingsbury — [jepsen.io/analyses](https://jepsen.io/analyses).
- Athalye, [Porcupine](https://github.com/anishathalye/porcupine) —
  linearizability checking done properly; Wing and Gong, *Testing and
  Verifying Concurrent Objects* (1993).
- FoundationDB, *Simulation and Testing*; TigerBeetle's VOPR write-ups — where
  the deterministic-simulation approach comes from.
- Bornholt et al., *Using Lightweight Formal Methods to Validate a Key-Value
  Storage Node in Amazon S3* (ShardStore, SOSP 2021), and AWS's
  [Shuttle](https://github.com/awslabs/shuttle).
- Vogels, [*Just make it scale: an Aurora DSQL story*](https://www.allthingsdistributed.com/2025/05/just-make-it-scale-an-aurora-dsql-story.html) (2025).
- Redis documentation, *High availability with Redis Sentinel* — the
  consistency-under-partitions section documents the acknowledged-write loss
  that mode A reproduces.

---

## Licence

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at
your option.
