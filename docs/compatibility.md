# Modules & Compatibility Reference

## Module Layout

The module layout mirrors npm `autobee` 2.12.1:

| Module | Reference |
| --- | --- |
| `base` | `index.js`: `Autobee`, the session and its drain loop |
| `apply_view` | `lib/apply-view.js` and the `Handlers` trait an application implements |
| `apply_calls` | `lib/apply-calls.js`: the host an apply handler calls back through |
| `writers` | `lib/writers.js`: active writers, pending queue, coupler |
| `system` | `lib/system.js`: system tree, writer records, system info |
| `topo` | `lib/topo.js`: deterministic ordering and replay of oplog batches |
| `witness` | `lib/witness.js`: witness weight resolution |
| `promotions` | `lib/promotions.js`: grant hints and pending promotions |
| `boot` | `lib/boot.js`: local writer, bootstrap core, stored boot record |
| `fast_forward` | `lib/fast-forward.js`: the boot-time landing search |
| `trusted` | `lib/trusted.js`: the fast-forward trust cache |
| `migrations` | `lib/migrations.js`, reduced to the boot-time decision |
| `encryption` | `lib/encryption.js`: system, view, and writer encryption |
| `encoding` | `lib/encoding.js` and `encoding/legacy.js` |
| `order_hash` | `advanceHash` from `lib/system.js` |
| `updates` | `lib/updates.js` |
| `types` | Shared data structures passed between modules |
| `constants` | `lib/constants.js` |
| `core_coupler` | `core-coupler`: coupled-core announcements |
| `wakeup` | `autobee-wakeup`: one wakeup session per capability |

## Compatibility Fixtures

Every fixture is recorded from npm `autobee` **2.12.1** on `hyperbee2` **2.21.4**, `corestore` **7.16.1**, and `hypercore` **11.40.3**, not synthesized from Rust expectations:

- `fixtures/encoding-reference.json`: all 97 schema types at every version the reference can encode, plus 57 exported helper calls (value padding and envelopes, legacy decode-only types).
- `fixtures/encryption-reference.json`: constants, 122 encryption cases across system, view, and writer modes, 10 padding/envelope anchors, and 60 order-hash transitions.
- `fixtures/boot-reference.json`: 13 boot scenarios.
- `fixtures/append-batch-reference.json`: one `append([a, b, c])` call, its three oplog blocks, and the batch coordinates the handler receives.
- `fixtures/units-reference.json`: 15 trigger steps, 3 genesis and 15 trust steps, 3 change scenarios, and 10 apply-call steps. Trigger steps drive `Writer::waiting` and `ActiveWriters::notify_batch`, where `writers` folds `lib/triggers.js`.
- `fixtures/traces/`: 7 recorded sessions (`single-writer`, `concurrent-writers`, `add-remove`, `optimistic`, `reorder`, `late-joiner`, `fast-forward-landing`) holding 169 flushed batches, 169 hash transitions, 169 apply calls, and 30 topo calls. Replayed as live sessions over in-process streams (`tests/autobee_traces.rs`), as system flushes with KV operations, physical blocks, undos, and booting onto another peer's core (`tests/system_traces.rs`), as topo sort/linearize calls (`tests/topo_traces.rs`), and as fast-forward landings with download presence (`tests/fast_forward.rs`).

## Live JS Interop Suites

Both tests are `#[ignore]` because they require Node.js and `npm install` in `tests/js`; run with `cargo test -- --include-ignored`:

- `tests/interop.rs`: npm `autobee` 2.12.1 and this crate as peers on a local HyperDHT testnet. The JS owner grants the Rust writer, both append, both converge on system heads, hash, view rows, and oplog bytes, the Rust peer reopens the same storage and resumes, and finally the roles swap.
- `tests/wakeup.rs`: npm `autobee-wakeup` 1.2.1 and `wakeup` on one capability; each side answers the other's lookup and the answer lands in the other's hint sink.

## Regenerating Fixtures

Requires Node.js 22 or later:

```sh
cd fixtures/gen && npm install
node boot.mjs && node encoding.mjs && node encryption.mjs && node units.mjs
node append-batch.mjs && node record/run.mjs
```

`record/run.mjs` writes `fixtures/traces/*.json`, `append-batch.mjs` writes the multi-append reference, and the other scripts write the `*-reference.json` files.
