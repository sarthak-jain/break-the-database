//! **Break The Database** — a 5-node replicated key-value store you can break
//! from a browser tab.
//!
//! The crate is layered so that the interesting parts never know a browser
//! exists:
//!
//! ```text
//!   lib.rs        wasm-bindgen boundary  <- the ONLY browser-aware file
//!   cluster.rs    World: 5 replicas + 1 client + 1 checker + mode switch
//!   client.rs     sequential workload, records the history
//!   history.rs    the safety checker
//!   replication/  primary_backup.rs (mode A) | quorum.rs (mode B)
//!   kv.rs         domain types and the wire format
//!   sim.rs        deterministic event-driven network simulator
//! ```
//!
//! Everything below `lib.rs` is plain `#![no_std]`-shaped Rust with no I/O,
//! no threads, no clock and no unseeded randomness, which is why the same
//! code runs under `cargo test` for a hundred thousand seeds and inside a
//! `requestAnimationFrame` loop in a tab.

pub mod chaos;
pub mod client;
pub mod cluster;
pub mod history;
pub mod kv;
pub mod replication;
pub mod sim;

use cluster::{Fault, Replay, World};
use kv::Mode;
use wasm_bindgen::prelude::*;

/// The handle JavaScript holds. One owner all the way down: JS owns the
/// `Demo`, the `Demo` owns the `World`, the `World` owns the `Sim`, the `Sim`
/// owns the nodes. No `Rc`, no `RefCell`, nothing shared.
#[wasm_bindgen]
pub struct Demo {
    world: World,
}

#[wasm_bindgen]
impl Demo {
    /// `u32` rather than `u64` for the seed: `wasm-bindgen` maps `u64` to a
    /// JS `BigInt`, which is awkward to put in a URL. Widened internally.
    #[wasm_bindgen(constructor)]
    pub fn new(seed: u32, quorum_mode: bool) -> Demo {
        Demo {
            world: World::new(
                if quorum_mode {
                    Mode::Quorum
                } else {
                    Mode::PrimaryBackup
                },
                seed as u64,
            ),
        }
    }

    /// Rebuild a run from a share link's JSON payload.
    #[wasm_bindgen(js_name = fromReplay)]
    pub fn from_replay(json: &str) -> Result<Demo, JsError> {
        let replay: Replay = serde_json::from_str(json)
            .map_err(|e| JsError::new(&format!("bad replay link: {e}")))?;
        Ok(Demo {
            world: World::replay(&replay),
        })
    }

    /// Advance the simulation by `n` events. The UI calls this once per
    /// animation frame with a step budget rather than once per event, so that
    /// the speed slider changes simulation speed and not frame rate.
    pub fn step(&mut self, n: usize) -> usize {
        self.world.run_steps(n)
    }

    /// Everything the UI needs to draw one frame, as a plain JS object.
    pub fn snapshot(&self) -> Result<JsValue, JsError> {
        serde_wasm_bindgen::to_value(&self.world.snapshot())
            .map_err(|e| JsError::new(&format!("snapshot: {e}")))
    }

    #[wasm_bindgen(js_name = shareLink)]
    pub fn share_link(&self) -> Result<String, JsError> {
        serde_json::to_string(&self.world.to_replay())
            .map_err(|e| JsError::new(&format!("share link: {e}")))
    }

    pub fn broken(&self) -> bool {
        self.world.broken()
    }

    // ---- the fault buttons ----

    pub fn kill(&mut self, node: usize) {
        self.world.inject(Fault::Kill { node });
    }
    pub fn revive(&mut self, node: usize) {
        self.world.inject(Fault::Revive { node });
    }
    pub fn pause(&mut self, node: usize) {
        self.world.inject(Fault::Pause { node });
    }
    pub fn resume(&mut self, node: usize) {
        self.world.inject(Fault::Resume { node });
    }
    pub fn cut(&mut self, a: usize, b: usize) {
        self.world.inject(Fault::Cut { a, b });
    }
    pub fn reconnect(&mut self, a: usize, b: usize) {
        self.world.inject(Fault::Reconnect { a, b });
    }
    pub fn split(&mut self, at: usize) {
        self.world.inject(Fault::Split { at });
    }
    #[wasm_bindgen(js_name = dropProb)]
    pub fn drop_prob(&mut self, p: f64) {
        self.world.inject(Fault::DropProb { p });
    }
    #[wasm_bindgen(js_name = slowLinks)]
    pub fn slow_links(&mut self, extra_ms: u32) {
        self.world.inject(Fault::SlowLinks {
            extra_ms: extra_ms as u64,
        });
    }
    #[wasm_bindgen(js_name = healAll)]
    pub fn heal_all(&mut self) {
        self.world.inject(Fault::HealAll);
    }

    /// Heal every fault, let the cluster settle, and check that nothing
    /// acknowledged went missing. The "prove it" button.
    #[wasm_bindgen(js_name = quiesceAndCheck)]
    pub fn quiesce_and_check(&mut self) -> usize {
        self.world.quiesce_and_check(400_000)
    }

    #[wasm_bindgen(js_name = setMode)]
    pub fn set_mode(&mut self, quorum_mode: bool) {
        self.world.set_mode(if quorum_mode {
            Mode::Quorum
        } else {
            Mode::PrimaryBackup
        });
    }

    pub fn reset(&mut self, seed: u32) {
        let mode = self.world.mode;
        self.world = World::new(mode, seed as u64);
    }
}
