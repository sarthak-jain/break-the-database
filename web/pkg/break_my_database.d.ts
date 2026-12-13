/* tslint:disable */
/* eslint-disable */

/**
 * The handle JavaScript holds. One owner all the way down: JS owns the
 * `Demo`, the `Demo` owns the `World`, the `World` owns the `Sim`, the `Sim`
 * owns the nodes. No `Rc`, no `RefCell`, nothing shared.
 */
export class Demo {
    free(): void;
    [Symbol.dispose](): void;
    broken(): boolean;
    cut(a: number, b: number): void;
    dropProb(p: number): void;
    /**
     * Rebuild a run from a share link's JSON payload.
     */
    static fromReplay(json: string): Demo;
    healAll(): void;
    kill(node: number): void;
    /**
     * `u32` rather than `u64` for the seed: `wasm-bindgen` maps `u64` to a
     * JS `BigInt`, which is awkward to put in a URL. Widened internally.
     */
    constructor(seed: number, quorum_mode: boolean);
    pause(node: number): void;
    /**
     * Heal every fault, let the cluster settle, and check that nothing
     * acknowledged went missing. The "prove it" button.
     */
    quiesceAndCheck(): number;
    reconnect(a: number, b: number): void;
    reset(seed: number): void;
    resume(node: number): void;
    revive(node: number): void;
    setMode(quorum_mode: boolean): void;
    shareLink(): string;
    slowLinks(extra_ms: number): void;
    /**
     * Everything the UI needs to draw one frame, as a plain JS object.
     */
    snapshot(): any;
    split(at: number): void;
    /**
     * Advance the simulation by `n` events. The UI calls this once per
     * animation frame with a step budget rather than once per event, so that
     * the speed slider changes simulation speed and not frame rate.
     */
    step(n: number): number;
}

export type InitInput = RequestInfo | URL | Response | BufferSource | WebAssembly.Module;

export interface InitOutput {
    readonly memory: WebAssembly.Memory;
    readonly __wbg_demo_free: (a: number, b: number) => void;
    readonly demo_broken: (a: number) => number;
    readonly demo_cut: (a: number, b: number, c: number) => void;
    readonly demo_dropProb: (a: number, b: number) => void;
    readonly demo_fromReplay: (a: number, b: number) => [number, number, number];
    readonly demo_healAll: (a: number) => void;
    readonly demo_kill: (a: number, b: number) => void;
    readonly demo_new: (a: number, b: number) => number;
    readonly demo_pause: (a: number, b: number) => void;
    readonly demo_quiesceAndCheck: (a: number) => number;
    readonly demo_reconnect: (a: number, b: number, c: number) => void;
    readonly demo_reset: (a: number, b: number) => void;
    readonly demo_resume: (a: number, b: number) => void;
    readonly demo_revive: (a: number, b: number) => void;
    readonly demo_setMode: (a: number, b: number) => void;
    readonly demo_shareLink: (a: number) => [number, number, number, number];
    readonly demo_slowLinks: (a: number, b: number) => void;
    readonly demo_snapshot: (a: number) => [number, number, number];
    readonly demo_split: (a: number, b: number) => void;
    readonly demo_step: (a: number, b: number) => number;
    readonly __wbindgen_malloc: (a: number, b: number) => number;
    readonly __wbindgen_realloc: (a: number, b: number, c: number, d: number) => number;
    readonly __wbindgen_free: (a: number, b: number, c: number) => void;
    readonly __wbindgen_externrefs: WebAssembly.Table;
    readonly __externref_table_dealloc: (a: number) => void;
    readonly __wbindgen_start: () => void;
}

export type SyncInitInput = BufferSource | WebAssembly.Module;

/**
 * Instantiates the given `module`, which can either be bytes or
 * a precompiled `WebAssembly.Module`.
 *
 * @param {{ module: SyncInitInput }} module - Passing `SyncInitInput` directly is deprecated.
 *
 * @returns {InitOutput}
 */
export function initSync(module: { module: SyncInitInput } | SyncInitInput): InitOutput;

/**
 * If `module_or_path` is {RequestInfo} or {URL}, makes a request and
 * for everything else, calls `WebAssembly.instantiate` directly.
 *
 * @param {{ module_or_path: InitInput | Promise<InitInput> }} module_or_path - Passing `InitInput` directly is deprecated.
 *
 * @returns {Promise<InitOutput>}
 */
export default function __wbg_init (module_or_path?: { module_or_path: InitInput | Promise<InitInput> } | InitInput | Promise<InitInput>): Promise<InitOutput>;
