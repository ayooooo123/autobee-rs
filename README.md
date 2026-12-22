# autobee-rs

`autobee-rs` is a Rust port of npm [`autobee`](https://www.npmjs.com/package/autobee) **2.12.1** for deterministic multi-writer [`hyperbee-rs`](../hyperbee-rs) (`hyperbee2` **2.21.4**) views over [`hypercore-rs`](../hypercore-rs) and [`corestore-rs`](../corestore-rs). It is built for Rust P2P developers who need multi-writer replicated indexes whose oplog blocks, system blocks, encodings, topology order, fast-forward landings, and writer records interoperate byte for byte with Node.js `autobee` peers.

## Quick Start

```rust,no_run
use std::sync::Arc;
use autobee::apply_calls::{ApplyCalls, BoxFuture, Result as HandlerResult};
use autobee::apply_view::Handlers;
use autobee::base::Autobee;
use autobee::types::Node;
use autobee::updates::Changes;
use bytes::Bytes;
use corestore::Corestore;
use hyperbee::Bee;

struct KvHandlers;

impl Handlers for KvHandlers {
    fn apply<'a, 'b>(
        &'a self,
        nodes: &'a [Node],
        view: &'a Bee,
        _host: &'a ApplyCalls<'a, 'b>,
    ) -> BoxFuture<'a, HandlerResult<()>> {
        Box::pin(async move {
            let mut batch = view.batch();
            for node in nodes {
                if let Some(value) = &node.value {
                    batch.put(value.clone(), value.clone());
                }
            }
            batch
                .flush()
                .await
                .map_err(|err| Box::new(err) as Box<dyn std::error::Error + Send + Sync>)?;
            Ok(())
        })
    }

    fn update<'a>(&'a self, _view: &'a Bee, _changes: &'a Changes) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }
}

# async fn demo(store: &Corestore) -> autobee::base::Result<()> {
let auto = Autobee::open(store, None, Arc::new(KvHandlers) as Arc<dyn Handlers>).await?;
auto.append(vec![Bytes::from_static(b"hello")], false).await?;
auto.update().await?;
auto.close().await?;
# Ok(()) }
```

Requires Rust **1.95+** (2024 edition) and these sibling checkouts: `../compact-encoding-rs`, `../corestore-rs`, `../hyperbee-rs`, `../hypercore-id-encoding-rs`, `../hypercore-rs`, `../hypercore-storage-rs`, `../hyperschema-rs`, `../peeroxide`, `../protomux-rs`, `../protomux-wakeup-rs`, and `../tinyrocks-rs`. `../peeroxide` is required to compile the tests because `[patch.crates-io]` points to it.

## Architecture & Drain Semantics

One `Autobee` owns one writer's materialised state: its local oplog, its `system` and `view` cores under `autobee/<local>/view/...`, the remote writers it follows, and a single driver task that drains batches in the reference's deterministic order.

- **Atomic batches & detached drain:** Multi-value appends enter the local writer queue atomically so the drain cannot split a batch. Every `append`, `wakeup`, and `update` bumps one counter and awaits the drain that consumes it; dropping a caller future never aborts a drain halfway. Hints arriving independently also wake the driver.
- **Errors vs `interrupt()`:** Any drain error other than an application `interrupt()` closes the session without persisting or resuming the failed batch (reopen to recover). An `interrupt()` keeps the session open: `interrupted()` returns its reason, `last_error()` reports `Apply interrupted`, the interrupted call returns that error, and no later drain runs.
- **Clean teardown:** `close()` closes opened core sessions before awaiting the driver so a drain waiting on an unserved block exits promptly.
- **Live interop:** System info, view rows, and oplog bytes converge across Rust and npm `autobee` peers, reopened peers resume cleanly, and either side can own a channel the other writes to.

## Not Ported

Deliberate cuts, refused rather than half-ported:

- Legacy autobase storage (pre-v3 system info is rejected with `LEGACY_AUTOBASE_STORAGE`).
- Named sessions and `signedLength` (peers announce `{key, length}`).
- `_bootFromNetwork` (booting a legacy manifest over the network).
- `setLocal` (one local writer per session lifetime).
- `compactMaybe` / reindexing (every core uses manifest v3, so compaction is unreachable).
- `moveTo` / `replay` (not on the writable path).
- Custom encryption provider (`Autobee::open` refuses encrypted sessions; the encryption codecs themselves are ported and fixture-tested).

## Deviations from npm

Each bounds hostile input or adopts an upstream fix without changing applied bytes or order:

- **Batch coordinate checks:** At ingestion, the *i*-th block must have `batch.start == i` and `batch.end` counting down to `0`; invalid coordinates freeze the writer instead of hanging the reorder walk. An unreadable batch in system history is a drain error.
- **Bounded fast-forward search:** At most 64 fast-forward candidates resolve concurrently per round; the rest wait for the next round.
- **Local reset on fast-forward (`refresh`):** Resets the local writer's `processed` count (matching `autobee` 2.13 `reset()`) so local nodes applied before a landing are re-applied to the landed system before flushing.
- **Store ownership on `close()`:** Closes sessions opened by `Autobee`, not the caller's `Corestore`.
- **Read-only wakeup:** A read-only store opens remote writer cores without joining the wakeup group.
- **Trust cache eviction:** `removeWriter` forgets that writer's cached fast-forward trust answer immediately (not only on undo).

## Known Reference Flaws

Reproduced intentionally so Rust views do not fork from JS peers:

- Approvals fold into the system before `canApply` runs, allowing a stranger's self-approving optimistic block or a removed writer's block to admit a key (`autobee` 2.12.1 `_applyBatch` / `addWriter`). Your `Handlers::apply` must enforce writer roles itself: drop non-optimistic nodes with `weight < 1` and treat removed writers as non-writable.

## Tests

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test                                # unit + all recorded JS fixtures (no Node needed)
cd tests/js && npm install && cd ../..
cargo test -- --include-ignored           # adds live JS interop + wakeup tests
```

The owner/writer convergence barrier requires each round's appended view rows, not just equal peer snapshots: both peers may briefly agree on the old state while an append waits on its links.

## Documentation

- [`docs/compatibility.md`](docs/compatibility.md) — Module-to-JS layout map, recorded fixture catalog, live interop suites, and fixture regeneration steps.

## License

Dual-licensed under MIT OR Apache-2.0.
