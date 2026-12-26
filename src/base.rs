//! `autobee/index.js`: the session that owns the local system, the view, the
//! active writers and the drain loop.
//!
//! One `Autobee` is one writer's materialised state: its own `system` and
//! `view` cores under `autobee/<local>/view/...`, its local oplog, and the
//! remote writers it follows. Only the driver task drains, as the reference's
//! detached `_draining` promise does. Every public mutation (`append`,
//! `wakeup`, `update`) bumps a single counter and awaits the drain that
//! consumes it, so dropping a caller's future never aborts a drain halfway.
//!
//! Cuts, all unreachable for PearTube and refused rather than half-ported:
//! legacy autobase migration (`SystemBee::reset` fails on old storage), the
//! reindex/compact path (`_isReindexing` is false because every core this crate
//! opens uses manifest version 3), and `setLocal` rotation. `moveTo`/`replay`
//! are not part of the writable path.

use std::collections::HashMap;
use std::sync::{
    Arc, Mutex as StdMutex, MutexGuard as StdMutexGuard, Weak,
    atomic::{AtomicBool, AtomicU64, Ordering},
};

use corestore::{Corestore, GetOptions, GroupNotify};
use hyperbee::{Bee, Head as BeeHead};
use hypercore::core::{Core, Session};
use tokio::sync::{Mutex, Notify, watch};
use tokio::task::JoinHandle;

use crate::apply_calls::{AddWriterOptions, ApplyCalls};
use crate::apply_view::{ApplyView, Handlers, WakeupCapability};
use crate::fast_forward::{FastForward, FromOptions, Host, Landing};
use crate::system::SystemBee;
use crate::trusted::{Genesis, TrustedPeers};
use crate::types::{Key, Link, Node, Views};
use crate::updates::UpdateChanges;
use crate::wakeup::{AutobeeWakeup, UNKNOWN_LENGTH, WakeupBase};
use crate::writers::{ActiveWriters, Coupler, DEFAULT_MAX_UNTRUSTED_WRITERS, PendingNext};

pub type Error = Box<dyn std::error::Error + Send + Sync>;
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// `DEFAULT_ACK_THRESHOLD`.
const DEFAULT_ACK_THRESHOLD: u64 = 32;

/// Fast-forward candidates resolved per search round. The reference resolves
/// all of them at once; announced keys are free to forge, so the rest wait
/// for the next round.
const MAX_FF_CANDIDATES: usize = 64;

/// Cooperative time-slice budget for multi-batch drains and reorder replays so
/// concurrent streaming and HTTP tasks on the same Tokio runtime are not starved.
const DRAIN_YIELD_BUDGET: std::time::Duration = std::time::Duration::from_millis(16);

struct CooperativeBudget {
    slice_start: std::time::Instant,
    steps: usize,
}

impl CooperativeBudget {
    fn new() -> Self {
        Self {
            slice_start: std::time::Instant::now(),
            steps: 0,
        }
    }

    /// Yield cooperatively after applying multiple batches or once the current
    /// batch step exceeds [`DRAIN_YIELD_BUDGET`].
    async fn checkpoint(&mut self) {
        self.steps = self.steps.saturating_add(1);
        if self.steps > 1 || self.slice_start.elapsed() >= DRAIN_YIELD_BUDGET {
            tokio::task::yield_now().await;
            self.slice_start = std::time::Instant::now();
            self.steps = 0;
        }
    }
}

/// `stats`: the counters the reference exposes for tests and logs.
#[derive(Debug, Default)]
pub struct Stats {
    pub undos: AtomicU64,
    pub fast_forwards: AtomicU64,
    pub drains: AtomicU64,
    pub applies: AtomicU64,
    pub appends: AtomicU64,
}

/// A hook called after every system flush, for trace tests that compare each
/// flush's system and view core contents. Cheap and inert when unset.
pub trait FlushObserver: Send + Sync {
    /// `system_length`/`view_length` are the local system and view core
    /// lengths: `Bee::length()` is the moved-to root, not the local core.
    fn flushed(
        &self,
        flushes: u64,
        batch: &[Node],
        system: &SystemBee,
        system_length: u64,
        view: &Bee,
        view_length: u64,
    );
}

/// The drain's request counter, the wake the driver waits on (`_bumpSignal`
/// and `bumping`) and the drain progress callers await (`_draining`).
struct Bump {
    pending: AtomicU64,
    /// Every bump ever made; a bump's number is its ticket.
    requested: AtomicU64,
    wake: Notify,
    drained: watch::Sender<Drained>,
}

/// What the driver has drained so far.
#[derive(Default)]
struct Drained {
    /// Every ticket up to here is drained.
    done: u64,
    /// The drain that failed, as its first and last ticket and the error. A
    /// drain error closes the session and an interrupt stops every later
    /// drain, so there is at most one.
    failed: Option<(u64, u64, Arc<str>)>,
    closed: bool,
}

impl Default for Bump {
    fn default() -> Self {
        Self {
            pending: AtomicU64::new(0),
            requested: AtomicU64::new(0),
            wake: Notify::new(),
            drained: watch::channel(Drained::default()).0,
        }
    }
}

impl Bump {
    /// Marks work for the driver and returns the ticket a caller can await.
    fn bump(&self) -> u64 {
        self.pending.fetch_add(1, Ordering::SeqCst);
        let ticket = self.requested.fetch_add(1, Ordering::SeqCst) + 1;
        self.wake.notify_one();
        ticket
    }

    fn requested(&self) -> u64 {
        self.requested.load(Ordering::SeqCst)
    }

    fn take(&self) -> u64 {
        self.pending.load(Ordering::SeqCst)
    }

    /// Collapse the counter to "one more pass" without losing a bump that
    /// landed between the pass and this call (JS is single-threaded here).
    fn keep_one(&self) {
        let _ = self
            .pending
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |pending| {
                Some(if pending <= 1 { 0 } else { 1 })
            });
    }

    /// Every ticket up to `upto` is drained; `error` fails the tickets this
    /// drain took.
    fn finish(&self, upto: u64, error: Option<&Error>) {
        self.drained.send_modify(|state| {
            if let Some(error) = error
                && state.failed.is_none()
            {
                state.failed = Some((state.done + 1, upto, Arc::from(error.to_string())));
            }
            state.done = state.done.max(upto);
        });
    }

    fn close(&self) {
        self.drained.send_modify(|state| state.closed = true);
    }

    /// Waits until the driver drained `ticket` or the session closed.
    async fn wait(&self, ticket: u64) -> Result<()> {
        let mut drained = self.drained.subscribe();
        loop {
            {
                let state = drained.borrow_and_update();
                if state.done >= ticket || state.closed {
                    return match &state.failed {
                        Some((first, last, error)) if (*first..=*last).contains(&ticket) => {
                            Err(std::io::Error::other(error.to_string()).into())
                        }
                        _ => Ok(()),
                    };
                }
            }
            if drained.changed().await.is_err() {
                return Ok(());
            }
        }
    }
}

/// The mutable odds and ends the drain carries between steps. One std mutex,
/// never held across an await.
#[derive(Default)]
struct Seeds {
    previous_drain: u64,
    boot_from: Option<Link>,
    fast_forward_to: Option<Landing>,
    fast_forwarding: bool,
    ff_searching: bool,
    /// `_ffCandidates`, in first-seen order, longest length per key.
    candidates: Vec<(Key, u64)>,
    /// Where each key sits in `candidates`.
    candidate_index: HashMap<Key, usize>,
    local_system_start: u64,
    local_system_length: u64,
    local_view_start: u64,
    local_view_length: u64,
    local_flushes: u64,
    /// `_ackFlushes`, with -1 as "not resolved yet".
    ack_flushes: i64,
    acking: bool,
    ff_result: Option<Landing>,
}

struct WakeupHost {
    bootstrap: Core,
    links: StdMutex<Vec<Link>>,
    bump: Arc<Bump>,
    wakeup: StdMutex<Option<Weak<AutobeeWakeup>>>,
}

impl WakeupBase for WakeupHost {
    fn bootstrap(&self) -> Core {
        self.bootstrap.clone()
    }

    fn wakeup_writers(&self) -> Vec<Link> {
        self.links.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    fn bump_soon(&self) {
        self.bump.bump();
    }
}

impl Coupler for WakeupHost {
    fn add(&self, core: Core) -> bool {
        let wakeup = self
            .wakeup
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .and_then(Weak::upgrade);
        wakeup.is_some_and(|wakeup| wakeup.add_core(core))
    }

    fn remove(&self, core: &Core) -> bool {
        let wakeup = self
            .wakeup
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .and_then(Weak::upgrade);
        wakeup.is_some_and(|wakeup| wakeup.remove_core(core))
    }
}

pub struct Autobee {
    pub key: Key,
    id: String,
    pub local_key: Key,
    pub bootstrap: Session,
    /// The local writer's core handle; the writer session closes it.
    pub local: Core,
    pub system: Mutex<SystemBee>,
    pub writers: Arc<Mutex<ActiveWriters>>,
    /// `base.writable`, mirrored out of the writers lock so a sync reader never blocks.
    writable_flag: Arc<AtomicBool>,
    /// Read-only snapshot moved to the working view's head before `update`.
    pub view: ApplyView,
    pub working_view: ApplyView,
    pub store: Corestore,
    pub trusted: TrustedPeers,
    pub wakeup: Arc<AutobeeWakeup>,
    pub stats: Stats,
    pub wakeup_capability: Option<WakeupCapability>,
    bump: Arc<Bump>,
    handlers: Arc<dyn Handlers>,
    system_store: Corestore,
    view_store: Corestore,
    /// The scope every oplog read opens its sessions in, so `close` can end a
    /// read parked on a block no peer serves.
    reads: Corestore,
    /// The local root cores of the system and view trees. `Bee::key()` and
    /// `Bee::length()` follow the moved-to root, so the local ones are kept.
    system_core: Core,
    view_core: Core,
    seeds: StdMutex<Seeds>,
    history: Mutex<Option<hyperbee::ChangesStream>>,
    applying: StdMutex<Option<Vec<Node>>>,
    interrupted: StdMutex<Option<String>>,
    /// `_approvedPending`: the weight this writer already approved per key.
    approved_pending: StdMutex<HashMap<Key, u64>>,
    interrupting: AtomicBool,
    closed: AtomicBool,
    flushes: AtomicU64,
    genesis: AtomicBool,
    ack_threshold: u64,
    needs_update: AtomicBool,
    approval_check: AtomicBool,
    reindexed: AtomicBool,
    pre_applied: AtomicBool,
    ff_enabled: bool,
    conservative: bool,
    has_update: bool,
    wake_host: Arc<WakeupHost>,
    driver: StdMutex<Option<JoinHandle<()>>>,
    /// The spawned group-log reader (JS `_notifyHandler`), aborted with the session.
    group_updates: StdMutex<Option<JoinHandle<()>>>,
    /// The spawned `_searchFastForward` task, aborted with the session.
    ff_search: StdMutex<Option<JoinHandle<()>>>,
    weak_self: StdMutex<Weak<Autobee>>,
    last_error: StdMutex<Option<String>>,
    flush_observer: StdMutex<Option<Arc<dyn FlushObserver>>>,
}

impl Autobee {
    /// Boots the local writer, opens the system and view under its stable
    /// names, resumes the stored system head and starts the drain driver.
    pub async fn open(
        store: &Corestore,
        key: Option<Key>,
        handlers: Arc<dyn Handlers>,
    ) -> Result<Arc<Self>> {
        Self::open_shared(store, key, handlers, None).await
    }

    /// Opens on a node-wide wakeup swarm: a connection has one pairing owner,
    /// so every bee a node replicates on it must share that owner, as the JS
    /// node's single `ProtomuxWakeup` is shared between all its bees.
    pub async fn open_with_wakeup(
        store: &Corestore,
        key: Option<Key>,
        handlers: Arc<dyn Handlers>,
        swarm: Arc<protomux_wakeup::WakeupSwarm>,
    ) -> Result<Arc<Self>> {
        Self::open_shared(store, key, handlers, Some(swarm)).await
    }

    async fn open_shared(
        store: &Corestore,
        key: Option<Key>,
        handlers: Arc<dyn Handlers>,
        shared_swarm: Option<Arc<protomux_wakeup::WakeupSwarm>>,
    ) -> Result<Arc<Self>> {
        handlers.wait().await;
        if handlers.encryption_key().is_some() {
            return Err(std::io::Error::other(
                "encrypted Autobee sessions require the session encryption provider",
            )
            .into());
        }
        let boot = crate::boot::boot(
            store,
            key,
            crate::boot::Options {
                encryption_key: None,
                key_pair: handlers.key_pair(),
                ..Default::default()
            },
        )
        .await?;
        if boot.encryption_key.is_some() {
            return Err(std::io::Error::other(
                "encrypted Autobee sessions require the session encryption provider",
            )
            .into());
        }

        let local_key = *boot.local.key();
        let local = boot.local.core().clone();
        let local_id = hypercore_id_encoding::encode(&local_key);
        let bootstrap_key = boot.key;
        let discovery_key = *boot.bootstrap.discovery_key();
        let previous_drain = boot.previous_drain;

        let system_store = store.session();
        let view_store = store.session();
        let options = |name: &str| GetOptions {
            name: Some(format!("autobee/{local_id}/view/{name}").into_bytes()),
            manifest_version: Some(crate::constants::DEFAULT_MANIFEST_VERSION),
            inflight_range: Some((256, 512)),
            ..Default::default()
        };
        let system_core = Arc::new(system_store.get(options("system")).await?);
        let view_core = Arc::new(view_store.get(options("view")).await?);
        let system_key = *system_core.key();
        let view_key = *view_core.key();
        let system_local = system_core.core().clone();
        let view_local = view_core.core().clone();
        let mut system = SystemBee::new(Bee::from_session(&system_store, system_core).await?);
        let system_head = boot.system.map_or(
            BeeHead {
                key: system_key,
                length: 0,
            },
            |head| BeeHead {
                key: head.key,
                length: head.length,
            },
        );
        system.boot(system_head, None).await?;

        let bee = Bee::from_session(&view_store, view_core).await?;
        let view_head = system.view.unwrap_or(BeeHead {
            key: view_key,
            length: 0,
        });
        bee.move_to(view_head).await?;
        let snapshot = bee.snapshot().await?;
        let working_view = ApplyView::new(bee.clone(), handlers.as_ref());
        let view = ApplyView::new(snapshot, handlers.as_ref());

        let bump = Arc::new(Bump::default());
        let host = Arc::new(WakeupHost {
            bootstrap: boot.bootstrap.core().clone(),
            links: StdMutex::new(Vec::new()),
            bump: Arc::clone(&bump),
            wakeup: StdMutex::new(None),
        });
        let wakeup = match shared_swarm {
            Some(swarm) => Arc::new(AutobeeWakeup::with_swarm(host.clone(), swarm, false)),
            None => Arc::new(AutobeeWakeup::new(host.clone())),
        };
        let wake: crate::writers::Wake = {
            let bump = Arc::clone(&bump);
            Arc::new(move || {
                bump.bump();
            })
        };
        let mut writers =
            ActiveWriters::new(boot.local, wake, Some(host.clone() as Arc<dyn Coupler>));
        writers.update_local_state(&system, &bootstrap_key).await?;
        let writable_flag = writers.writable_flag();

        let flushes = system.flushes;
        let genesis = system.is_genesis();
        let fast_forward = handlers.fast_forward();
        let seeds = Seeds {
            previous_drain,
            boot_from: fast_forward
                .as_ref()
                .and_then(|options| options.boot.clone()),
            local_system_start: system_local.length(),
            local_view_start: view_local.length(),
            local_flushes: flushes,
            ack_flushes: -1,
            ..Default::default()
        };
        let capability = handlers.wakeup_capability();

        let auto = Arc::new(Self {
            key: bootstrap_key,
            id: hypercore_id_encoding::encode(&bootstrap_key),
            local_key,
            bootstrap: boot.bootstrap,
            local,
            system: Mutex::new(system),
            writers: Arc::new(Mutex::new(writers)),
            writable_flag,
            view,
            working_view,
            store: store.clone(),
            trusted: TrustedPeers::new(Arc::clone(&handlers)),
            wakeup: Arc::clone(&wakeup),
            stats: Stats::default(),
            wakeup_capability: capability,
            bump,
            ack_threshold: DEFAULT_ACK_THRESHOLD,
            has_update: handlers.has_update(),
            ff_enabled: fast_forward.is_some(),
            conservative: fast_forward
                .as_ref()
                .is_some_and(|options| options.conservative),
            handlers,
            reads: store.session(),
            system_store,
            view_store,
            system_core: system_local.clone(),
            view_core: view_local,
            seeds: StdMutex::new(seeds),
            history: Mutex::new(None),
            applying: StdMutex::new(None),
            interrupted: StdMutex::new(None),
            approved_pending: StdMutex::new(HashMap::new()),
            interrupting: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            flushes: AtomicU64::new(flushes),
            genesis: AtomicBool::new(genesis),
            needs_update: AtomicBool::new(false),
            approval_check: AtomicBool::new(true),
            reindexed: AtomicBool::new(false),
            pre_applied: AtomicBool::new(false),
            wake_host: host,
            driver: StdMutex::new(None),
            group_updates: StdMutex::new(None),
            ff_search: StdMutex::new(None),
            weak_self: StdMutex::new(Weak::new()),
            last_error: StdMutex::new(None),
            flush_observer: StdMutex::new(None),
        });

        *auto.weak_self.lock().unwrap_or_else(|e| e.into_inner()) = Arc::downgrade(&auto);
        *auto
            .wake_host
            .wakeup
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(Arc::downgrade(&wakeup));

        // `_registerWakeup`
        let capability = capability.unwrap_or(WakeupCapability {
            key: bootstrap_key,
            discovery_key,
        });
        auto.wakeup.recouple();
        // `writers.js` opens every remote writer core in the wakeup group, so
        // its head moving is a group update like the bootstrap's
        auto.writers.lock().await.group =
            (!auto.store.read_only()).then_some(capability.discovery_key);
        auto.wakeup
            .set_capability(capability.key, Some(capability.discovery_key));
        auto.refresh_wakeup_writers().await;

        // every writer core belongs to this bee's group, so an append anywhere
        // is a hint; the log also carries what happened while nobody listened
        if auto.bootstrap.key() != &auto.local_key && !auto.store.read_only() {
            auto.bootstrap.set_group(capability.discovery_key).await?;
        }
        let notify = auto.store.notify_group(capability.discovery_key)?;
        auto.drain_boot_hints(&notify).await?;
        auto.watch_group(notify);

        // `_bootOnline`: follow the system heads, or the bootstrap writer
        // before there are any, so a peer that never sends a wakeup still
        // has its blocks downloaded and applied
        let heads: Vec<Key> = {
            let system = auto.system.lock().await;
            if system.heads.is_empty() {
                vec![auto.key]
            } else {
                system.heads.iter().map(|head| head.key).collect()
            }
        };
        let trusted = auto.is_local_trusted().await;
        {
            let mut writers = auto.writers.lock().await;
            for key in heads {
                writers
                    .add(
                        &auto.store,
                        &auto.key,
                        key,
                        trusted,
                        DEFAULT_MAX_UNTRUSTED_WRITERS,
                    )
                    .await?;
            }
        }
        auto.refresh_wakeup_writers().await;

        spawn_driver(&auto);
        auto.update_acking().await;
        auto.bump_soon();

        Ok(auto)
    }

    fn lock_seeds(&self) -> StdMutexGuard<'_, Seeds> {
        self.seeds.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    /// The landing a fast-forward has scheduled but not applied yet.
    pub fn fast_forward_to(&self) -> Option<Landing> {
        self.lock_seeds().fast_forward_to
    }

    /// Records every system flush; used by the trace replay tests.
    pub fn set_flush_observer(&self, observer: Arc<dyn FlushObserver>) {
        *self
            .flush_observer
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(observer);
    }

    pub fn is_genesis(&self) -> bool {
        self.genesis.load(Ordering::Acquire)
    }

    pub fn flushes(&self) -> u64 {
        self.flushes.load(Ordering::Acquire)
    }

    pub fn is_interrupting(&self) -> bool {
        self.interrupting.load(Ordering::Acquire)
    }

    /// `base.interrupted`: the reason an apply handler gave `interrupt()`.
    pub fn interrupted(&self) -> Option<String> {
        self.interrupted
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn last_error(&self) -> Option<String> {
        self.last_error
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// `bumpSoon()`: mark work and let the driver pick it up.
    pub fn bump_soon(&self) {
        self.bump.bump();
    }

    /// `_onGroupUpdate`: a core in the group moved, so its head is news.
    fn on_group_update(&self, key: Key, length: u64) {
        self.wakeup.hint(&[Link { key, length }]);
        self.bump_soon();
    }

    /// `_drainBootHints`: hint the members that changed since the last drain,
    /// reading their lengths straight from storage instead of opening cores.
    async fn drain_boot_hints(&self, notify: &GroupNotify) -> Result<()> {
        let since = self.lock_seeds().previous_drain;
        let keys = notify.updates(since)?;
        if keys.is_empty() {
            return Ok(());
        }
        let discovery_keys = keys
            .iter()
            .map(hypercore::crypto::discovery_key)
            .collect::<Vec<_>>();
        let infos = self.store.storage_infos(&discovery_keys)?;
        let hints = keys
            .iter()
            .zip(infos)
            .map(|(key, head)| Link {
                key: *key,
                length: head.map_or(0, |head| head.length),
            })
            .collect::<Vec<_>>();
        self.wakeup.hint(&hints);
        Ok(())
    }

    /// Keeps reading the group log for as long as the bee lives.
    fn watch_group(&self, mut notify: GroupNotify) {
        let Some(auto) = self
            .weak_self
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .upgrade()
        else {
            return;
        };
        let weak = Arc::downgrade(&auto);
        let handle = tokio::spawn(async move {
            while let Some(update) = notify.next().await {
                let Some(auto) = weak.upgrade() else { break };
                auto.on_group_update(update.key, update.length);
            }
        });
        *self.group_updates.lock().unwrap_or_else(|e| e.into_inner()) = Some(handle);
    }

    /// `update()`: bump and wait for the drain that consumes it.
    pub async fn update(&self) -> Result<()> {
        let ticket = self.bump.bump();
        self.bump.wait(ticket).await
    }

    /// `updated()`: wait for the drains every bump so far asked for.
    pub async fn updated(&self) -> Result<()> {
        self.bump.wait(self.bump.requested()).await
    }

    /// `flush()`: the reference waits for boot here; boot is part of `open`.
    pub async fn flush(&self) -> Result<()> {
        self.updated().await
    }

    /// `_drain()`.
    async fn drain_inner(&self) -> Result<()> {
        self.run_pre_apply().await;
        self.stats.drains.fetch_add(1, Ordering::Relaxed);

        let boot_from = self.lock_seeds().boot_from.take();
        if let Some(head) = boot_from {
            self.wakeup.hint(std::slice::from_ref(&head));
            self.boot_from_head(head).await;
        }

        let mut changes = self.has_update.then(UpdateChanges::new);
        if let Some(changes) = changes.as_mut() {
            changes.track(
                head_of(self.working_view.bee().head()),
                head_of(self.system.lock().await.bee.head()),
            );
        }

        let mut pass_budget = CooperativeBudget::new();
        while !self.is_interrupting() && self.bump.take() > 0 {
            let result = self.drain_pass(changes.as_mut()).await;
            // the reference's `finally`: one bump survives so an append that
            // landed mid-pass gets its own pass
            self.bump.keep_one();
            result?;
            if !self.is_interrupting() && self.bump.take() > 0 {
                pass_budget.checkpoint().await;
            }
        }

        if self.is_interrupting() {
            return Ok(());
        }

        if self.needs_update.swap(false, Ordering::AcqRel) {
            self.update_view(changes.as_mut(), false).await?;
        }
        self.store_boot().await
    }

    /// One pass of the inner drain loop.
    async fn drain_pass(&self, changes: Option<&mut UpdateChanges>) -> Result<()> {
        let mut batch_budget = CooperativeBudget::new();
        loop {
            if self.is_interrupting() {
                break;
            }
            self.flush_wakeup().await?;
            if self.is_interrupting() {
                break;
            }

            if self.lock_seeds().fast_forward_to.is_some() {
                self.apply_fast_forward().await?;
                // the landing moved both heads: report from here, not across the jump
                if let Some(changes) = changes {
                    changes.track(
                        head_of(self.working_view.bee().head()),
                        head_of(self.system.lock().await.bee.head()),
                    );
                }
                self.needs_update.store(false, Ordering::Release);
                break;
            }

            if self.bump_pending_writers(false).await? {
                batch_budget.checkpoint().await;
                continue;
            }

            if !self.append_ack().await? {
                break;
            }
            self.needs_update.store(true, Ordering::Release);
            batch_budget.checkpoint().await;
        }

        self.flush_local().await?;
        if !self.is_interrupting() {
            let system = {
                let system = self.system.lock().await;
                fork_system(&system)
            };
            self.writers
                .lock()
                .await
                .refresh(&system, &self.key)
                .await?;
            self.refresh_wakeup_writers().await;
        }
        Ok(())
    }

    async fn run_pre_apply(&self) {
        if self.pre_applied.swap(true, Ordering::AcqRel) {
            return;
        }
        self.handlers.pre_apply(self.view.view()).await;
    }

    /// `_applyWakeupHints`.
    async fn apply_wakeup_hints(&self) -> Result<Vec<Link>> {
        let hints = self.wakeup.flush();
        if hints.is_empty() {
            return Ok(Vec::new());
        }
        self.lock_seeds().previous_drain = wall_clock();

        let mut results = Vec::new();
        for link in hints {
            let known = {
                let system = self.system.lock().await;
                system.get(&link.key, false, None).await?
            };
            // `_filterTracked`: a zero length always passes through and
            // re-activates the writer; a known length only skips a hint at or
            // behind what the system already has.
            if link.length != 0
                && let Some(info) = &known
                && (link.length == UNKNOWN_LENGTH || info.length >= link.length)
            {
                continue;
            }
            results.push(link);
        }

        for link in &results {
            let trusted = self.is_local_trusted().await;
            // an unknown length (JS `-1`) hints nothing to the writer but
            // still makes its head a fast-forward candidate
            let length = if link.length == UNKNOWN_LENGTH {
                0
            } else {
                link.length
            };
            self.writers
                .lock()
                .await
                .wakeup(
                    &self.store,
                    &self.key,
                    link.key,
                    length,
                    trusted,
                    DEFAULT_MAX_UNTRUSTED_WRITERS,
                )
                .await?;
        }
        Ok(results)
    }

    /// `_flushWakeup`.
    async fn flush_wakeup(&self) -> Result<()> {
        let hints = self.apply_wakeup_hints().await?;
        if hints.is_empty() {
            return Ok(());
        }
        self.queue_fast_forward(&hints);
        Ok(())
    }

    /// `_queueFastForward(hints)`.
    pub fn queue_fast_forward(&self, hints: &[Link]) {
        if !self.ff_enabled {
            return;
        }
        {
            let mut seeds = self.lock_seeds();
            for link in hints {
                if link.length == 0 {
                    continue;
                }
                // JS `previous < length` with `-1` as the smallest length
                match seeds.candidate_index.get(&link.key).copied() {
                    Some(index) => {
                        let previous = &mut seeds.candidates[index].1;
                        if *previous == UNKNOWN_LENGTH
                            || (link.length != UNKNOWN_LENGTH && *previous < link.length)
                        {
                            *previous = link.length;
                        }
                    }
                    None => {
                        let index = seeds.candidates.len();
                        seeds.candidate_index.insert(link.key, index);
                        seeds.candidates.push((link.key, link.length));
                    }
                }
            }
            if seeds.candidates.is_empty() || seeds.ff_searching {
                return;
            }
            if seeds.fast_forward_to.is_some() || seeds.fast_forwarding {
                return;
            }
            if self.is_interrupting()
                || self.closed.load(Ordering::Acquire)
                || seeds.boot_from.is_some()
            {
                return;
            }
            seeds.ff_searching = true;
        }

        let Some(auto) = self
            .weak_self
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .upgrade()
        else {
            self.lock_seeds().ff_searching = false;
            return;
        };
        let handle = tokio::spawn(async move {
            // `.finally(() => { this._ffSearching = null })`: a panic or an
            // abort must not leave the session unable to search again
            let _searching = SearchingGuard(Arc::clone(&auto));
            auto.search_fast_forward().await;
        });
        *self.ff_search.lock().unwrap_or_else(|e| e.into_inner()) = Some(handle);
    }

    /// `_searchFastForward`.
    async fn search_fast_forward(&self) {
        loop {
            let hints = {
                let mut seeds = self.lock_seeds();
                if seeds.candidates.is_empty()
                    || seeds.fast_forward_to.is_some()
                    || seeds.fast_forwarding
                    || self.is_interrupting()
                    || self.closed.load(Ordering::Acquire)
                    || seeds.boot_from.is_some()
                {
                    return;
                }
                let count = seeds.candidates.len().min(MAX_FF_CANDIDATES);
                let hints: Vec<_> = seeds.candidates.drain(..count).collect();
                let rest = seeds
                    .candidates
                    .iter()
                    .enumerate()
                    .map(|(index, (key, _))| (*key, index))
                    .collect();
                seeds.candidate_index = rest;
                hints
            };
            let heads: Vec<Link> = hints
                .into_iter()
                .map(|(key, length)| Link { key, length })
                .collect();
            let heads = self.read_candidate_heads(&heads).await;
            if heads.is_empty() {
                continue;
            }
            let ff = FastForward::from_heads(
                self,
                &heads,
                FromOptions {
                    skip_gap: false,
                    timeout: FastForward::DEFAULT_TIMEOUT,
                    ..Default::default()
                },
            )
            .await;
            let Some(mut ff) = ff else {
                continue;
            };
            if self.is_interrupting() || self.closed.load(Ordering::Acquire) {
                ff.close(self).await;
                return;
            }
            if let Ok(true) = self.run_fast_forward(&mut ff, false, false).await {
                return;
            }
        }
    }

    /// `_readCandidateHeads`: resolve each announced head to a readable oplog,
    /// all at once as the reference's `Promise.all` does, in hint order.
    async fn read_candidate_heads(&self, hints: &[Link]) -> Vec<crate::types::Head> {
        let Some(auto) = self
            .weak_self
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .upgrade()
        else {
            return Vec::new();
        };
        let mut reads = tokio::task::JoinSet::new();
        for (index, hint) in hints.iter().enumerate() {
            if hint.length == 0 {
                continue;
            }
            let auto = Arc::clone(&auto);
            let hint = hint.clone();
            reads.spawn(async move { (index, auto.resolve_oplog_hint(hint).await) });
        }
        let mut heads = Vec::new();
        while let Some(read) = reads.join_next().await {
            if let Ok((index, Some(node))) = read {
                heads.push((
                    index,
                    crate::types::Head {
                        key: Some(node.key),
                        length: node.length,
                    },
                ));
            }
        }
        heads.sort_by_key(|(index, _)| *index);
        heads.into_iter().map(|(_, head)| head).collect()
    }

    /// `_resolveOplogHint`.
    async fn resolve_oplog_hint(&self, hint: Link) -> Option<Node> {
        let core = self.open_core(hint.key).await?;
        // `Math.max(-1, core.length)`: an unknown length reads the core's head
        let length = if hint.length == UNKNOWN_LENGTH {
            0
        } else {
            hint.length
        };
        let max = length.max(core.length());
        let block =
            Host::read_oplog(self, Arc::clone(&core), max, FastForward::DEFAULT_TIMEOUT).await;
        let result = match block {
            Some(node) if max >= core.length() => Some(node),
            _ => {
                Host::read_oplog(
                    self,
                    Arc::clone(&core),
                    core.length(),
                    FastForward::DEFAULT_TIMEOUT,
                )
                .await
            }
        };
        core.close();
        result
    }

    /// `_runFastForward(ff, { force, rewind })`.
    async fn run_fast_forward(
        &self,
        ff: &mut FastForward,
        force: bool,
        rewind: bool,
    ) -> Result<bool> {
        let busy = {
            let mut seeds = self.lock_seeds();
            if seeds.fast_forward_to.is_some() || seeds.fast_forwarding {
                true
            } else {
                seeds.fast_forwarding = true;
                false
            }
        };
        if busy {
            ff.close(self).await;
            return Ok(false);
        }

        let result = ff.run(self).await;
        let flushes = ff.system.flushes;
        self.lock_seeds().fast_forwarding = false;

        let Some(landing) = result else {
            return Ok(false);
        };
        // never move backwards, a boot head can be older than what we already have
        if !rewind && flushes < self.flushes() {
            return Ok(false);
        }
        // apply ran while we searched; only drop it if it no longer moves forward
        if !force && flushes <= self.flushes() {
            return Ok(false);
        }

        self.lock_seeds().fast_forward_to = Some(landing);
        self.bump_soon();
        Ok(true)
    }

    /// `_bootFromHead`: gated boot straight onto an oplog head.
    async fn boot_from_head(&self, head: Link) -> bool {
        let timeout = FastForward::DEFAULT_TIMEOUT;
        let Some(node) = self.resolve_oplog_hint(head).await else {
            return false;
        };
        let oplog_head = crate::types::Head {
            key: Some(node.key),
            length: node.length,
        };
        let Some(mut ff) = FastForward::from_head(
            self,
            oplog_head,
            None,
            FromOptions {
                force: true,
                timeout,
                ..Default::default()
            },
        )
        .await
        else {
            return false;
        };
        self.run_fast_forward(&mut ff, true, false)
            .await
            .unwrap_or(false)
    }

    /// `_applyFastForward`.
    async fn apply_fast_forward(&self) -> Result<()> {
        let mut changes = self.has_update.then(UpdateChanges::new);
        if let Some(changes) = changes.as_mut() {
            changes.track(
                head_of(self.working_view.bee().head()),
                head_of(self.system.lock().await.bee.head()),
            );
        }

        let Some(landing) = self.lock_seeds().fast_forward_to else {
            return Ok(());
        };
        let to = landing.head;
        let from = self.system.lock().await.bee.head();

        if let Some(head) = to.key {
            let mut system = self.system.lock().await;
            system
                .bee
                .move_to(BeeHead {
                    key: head,
                    length: to.length,
                })
                .await?;
            system.reset(None).await?;
            self.flushes.store(system.flushes, Ordering::Release);
            self.genesis.store(system.is_genesis(), Ordering::Release);
        }
        let view = self.system.lock().await.view;
        let view_head = view.unwrap_or(BeeHead {
            key: self.working_view.bee().key(),
            length: 0,
        });
        self.working_view.bee().move_to(view_head).await?;

        self.approval_check.store(true, Ordering::Release);
        self.lock_seeds().fast_forward_to = None;

        let hints = self.apply_wakeup_hints().await?;
        self.queue_fast_forward(&hints);
        let system = {
            let system = self.system.lock().await;
            fork_system(&system)
        };
        self.writers
            .lock()
            .await
            .refresh(&system, &self.key)
            .await?;
        self.refresh_wakeup_writers().await;

        // we moved, so ask our peers to tell us their heads again
        self.wakeup.request_lookup();

        self.update_view(changes.as_mut(), true).await?;
        self.store_boot().await?;
        self.update_acking().await;

        self.stats.fast_forwards.fetch_add(1, Ordering::Relaxed);
        self.lock_seeds().ff_result = Some(Landing { head: to });
        let _ = from;
        Ok(())
    }

    /// `_bumpPendingWriters({ local })`.
    async fn bump_pending_writers(&self, local_only: bool) -> Result<bool> {
        // lock order is always system before writers; read writers first and
        // take a system copy so no await holds both
        let writable = self.writers.lock().await.writable;
        let system = {
            let system = self.system.lock().await;
            fork_system(&system)
        };
        let next = {
            let mut writers = self.writers.lock().await;
            let mut reader = Refs(self);
            writers
                .next_pending(&system, &mut reader, writable, local_only, wall_clock())
                .await
                .map_err(|err| match err {
                    crate::writers::SelectionError::System(err) => Error::from(err),
                    crate::writers::SelectionError::Witness(err) => err,
                })?
        };

        if std::env::var_os("AUTOBEE_DEBUG").is_some() {
            eprintln!(
                "[next {:?}] {:?}",
                &self.id[..6],
                match &next {
                    PendingNext::Idle => "idle".to_string(),
                    PendingNext::Missing { writer, links } => format!(
                        "missing {:?} {:?}",
                        &writer[..3],
                        links
                            .iter()
                            .map(|l| (&l.key[..3], l.length))
                            .collect::<Vec<_>>()
                    ),
                    PendingNext::Batch { writer, batch } =>
                        format!("batch {:?} len{}", &writer[..3], batch.len()),
                }
            );
        }
        match next {
            PendingNext::Idle => Ok(false),
            PendingNext::Missing { links, .. } => {
                let trusted = self.is_local_trusted().await;
                for link in links {
                    self.writers
                        .lock()
                        .await
                        .wakeup(
                            &self.store,
                            &self.key,
                            link.key,
                            link.length,
                            trusted,
                            DEFAULT_MAX_UNTRUSTED_WRITERS,
                        )
                        .await?;
                }
                Ok(true)
            }
            PendingNext::Batch { writer, batch } => {
                let optimistic = self.handlers.optimistic() && batch[0].optimistic;
                let (is_added, is_removed, referrals) = {
                    let writers = self.writers.lock().await;
                    let info = writers.get(&writer);
                    (
                        info.is_some_and(|writer| writer.is_added),
                        info.is_some_and(|writer| writer.is_removed),
                        writers.has_referrals(&writer),
                    )
                };
                if optimistic || is_added || (is_removed && referrals) {
                    self.process_batch(batch.clone()).await?;
                } else {
                    self.writers.lock().await.remove_pending(&writer);
                    return Ok(true);
                }
                let length = batch.last().map_or(0, |node| node.length);
                self.writers.lock().await.notify_batch(&writer, length);
                self.needs_update.store(true, Ordering::Release);
                Ok(true)
            }
        }
    }

    /// `prepareBatch`.
    async fn prepare_batch(&self, batch: &[Node]) -> Result<crate::types::SortResult> {
        let mut batch = batch.to_vec();
        let weight = {
            let mut reader = Refs(self);
            crate::witness::resolve_weight(&mut reader, &batch[0]).await?
        };
        batch[0].weight = weight;
        for node in &mut batch[1..] {
            node.weight = weight;
        }
        self.writers.lock().await.set_batch_weight(&batch, weight);

        let system_hash = self.system.lock().await.hash;
        if batch[0].hash.is_some() && system_hash == batch[0].hash {
            let linking = {
                let system = self.system.lock().await;
                crate::topo::is_linking_all(&batch[0], &system.heads)
            };
            if linking {
                return Ok(crate::types::SortResult {
                    undo: None,
                    view: None,
                    tip: vec![batch.into_iter().map(Some).collect()],
                });
            }
        }

        let sort = {
            let mut reader = Refs(self);
            crate::topo::sort(&mut reader, batch.into_iter().map(Some).collect()).await?
        };
        // an empty tip would re-read the same batch forever; the reference
        // hangs here too (`core.get` before the oplog start)
        let Some(mut sort) = sort else {
            return Err(std::io::Error::other("system history names an unreadable batch").into());
        };

        if let Some(undo) = sort.undo {
            self.stats.undos.fetch_add(1, Ordering::Relaxed);
            self.trusted.clear();
            let mut system = self.system.lock().await;
            // an empty undo head resets the system to its own local core, as
            // `open` boots it; skipping the undo leaves head and view forked
            let view = system
                .undo(BeeHead {
                    key: undo.key.unwrap_or(*self.system_core.key()),
                    length: undo.length,
                })
                .await?;
            self.flushes.store(system.flushes, Ordering::Release);
            self.genesis.store(system.is_genesis(), Ordering::Release);
            let view = view.unwrap_or(BeeHead {
                key: self.working_view.bee().key(),
                length: 0,
            });
            sort.view = Some(crate::types::Head {
                key: Some(view.key),
                length: view.length,
            });
        }

        Ok(sort)
    }

    /// `_processBatch`.
    async fn process_batch(&self, batch: Vec<Node>) -> Result<()> {
        let mut stack = vec![batch];
        let mut replay_budget = CooperativeBudget::new();
        while let Some(batch) = stack.pop() {
            let sorted = self.prepare_batch(&batch).await?;
            if let Some(view) = sorted.view {
                let Some(key) = view.key else { continue };
                self.working_view
                    .bee()
                    .move_to(BeeHead {
                        key,
                        length: view.length,
                    })
                    .await?;
                for item in sorted.tip.into_iter().rev() {
                    stack.push(item.into_iter().flatten().collect());
                }
                continue;
            }

            // the nodes to apply carry the sort weight `prepareBatch` resolved;
            // the reference mutates the caller's array in place, so the stamped
            // entry replaces the original here (multi-value appends depend on it)
            let Some(stamped) = sorted.tip.into_iter().next() else {
                continue;
            };
            let batch: Vec<Node> = stamped.into_iter().flatten().collect();
            let Some(head) = batch.first() else { continue };

            if head.key == self.key && head.length == 1 {
                let host = ApplyCalls::new(self, None);
                host.add_writer(
                    head.key,
                    AddWriterOptions {
                        is_indexer: true,
                        weight: Some(self.handlers.bootstrap_weight()),
                    },
                )
                .await?;
            }

            self.apply_batch(&batch, head.optimistic).await?;
            if !stack.is_empty() || replay_budget.slice_start.elapsed() >= DRAIN_YIELD_BUDGET {
                replay_budget.checkpoint().await;
            }
        }
        Ok(())
    }

    /// `_applyBatch`.
    async fn apply_batch(&self, batch: &[Node], optimistic: bool) -> Result<()> {
        let local = batch[0]
            .core
            .as_ref()
            .is_some_and(|core| core.key() == &self.local_key);
        let mut user_batch = Vec::new();

        {
            let mut system = self.system.lock().await;
            for node in batch {
                system.add_node(node)?;
                if let Some(approvals) = &node.approvals {
                    for approval in approvals {
                        system
                            .add_writer(
                                approval.key,
                                crate::system::AddWriterOptions {
                                    weight: approval.weight,
                                    coord: Some(Link {
                                        key: node.key,
                                        length: node.length,
                                    }),
                                    carrier: node.weight,
                                    anchor: true,
                                    ..Default::default()
                                },
                            )
                            .await?;
                    }
                }
                if node.value.as_ref().is_some_and(|value| !value.is_empty()) {
                    user_batch.push(node.clone());
                }
            }
        }

        let can_apply = {
            let system = self.system.lock().await;
            system.can_apply(&batch[0].key, optimistic).await?
        };
        if can_apply {
            self.stats.applies.fetch_add(1, Ordering::Relaxed);
            *self.applying.lock().unwrap_or_else(|e| e.into_inner()) = Some(batch.to_vec());
            let result = {
                let host = ApplyCalls::new(self, Some(batch));
                self.working_view
                    .apply(&user_batch, self.handlers.as_ref(), &host)
                    .await
            };
            *self.applying.lock().unwrap_or_else(|e| e.into_inner()) = None;
            result?;
            if self.is_interrupting() {
                return Err(std::io::Error::other("Apply interrupted").into());
            }
        }

        if optimistic {
            self.system.lock().await.ack_writer(batch[0].key, 0).await?;
        }

        let changed = {
            let view = self.working_view.bee().head().unwrap_or(BeeHead {
                key: self.working_view.bee().key(),
                length: 0,
            });
            let mut system = self.system.lock().await;
            let (changed, _ops) = system.flush(batch, view).await?;
            self.flushes.store(system.flushes, Ordering::Release);
            self.genesis.store(system.is_genesis(), Ordering::Release);
            if local {
                let mut seeds = self.lock_seeds();
                seeds.local_system_length = self.system_core.length() - seeds.local_system_start;
                seeds.local_view_length = self.view_core.length() - seeds.local_view_start;
                seeds.local_flushes = system.flushes;
            }
            if let Some(observer) = self
                .flush_observer
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
            {
                observer.flushed(
                    system.flushes,
                    batch,
                    &system,
                    self.system_core.length(),
                    self.working_view.bee(),
                    self.view_core.length(),
                );
            }
            changed
        };

        let system = {
            let system = self.system.lock().await;
            fork_system(&system)
        };
        for (key, added) in changed {
            let trusted = self.is_local_trusted().await;
            let mut writers = self.writers.lock().await;
            if added {
                writers
                    .add(
                        &self.store,
                        &self.key,
                        key,
                        trusted,
                        DEFAULT_MAX_UNTRUSTED_WRITERS,
                    )
                    .await?;
                // JS `add` calls updateLocalState for the local key: a re-added
                // local writer must be writable before the next local flush
                if key == self.local_key {
                    writers.update_local_state(&system, &self.key).await?;
                }
            } else {
                writers.remove(&key, &system, &self.key).await?;
            }
        }
        self.refresh_wakeup_writers().await;
        Ok(())
    }

    /// `_appendAck`.
    async fn append_ack(&self) -> Result<bool> {
        let acking = self.lock_seeds().acking;
        if !acking && !self.reindexed.load(Ordering::Acquire) {
            return Ok(false);
        }
        if !self.writers.lock().await.writable {
            return Ok(false);
        }
        if self
            .writers
            .lock()
            .await
            .get(&self.local_key)
            .is_some_and(|writer| writer.appending())
        {
            return Ok(false);
        }

        if !self.reindexed.load(Ordering::Acquire) {
            if self.flushes_behind().await? < self.ack_threshold {
                return Ok(false);
            }
            if self.all_heads_trusted().await {
                return Ok(false);
            }
        }

        let (links, timestamp) = {
            let system = self.system.lock().await;
            (system.get_links(Some(&self.local_key)), system.timestamp)
        };
        let now = self.handlers.now();
        let timestamp = timestamp.max(now);
        let writable = self.writers.lock().await.writable;
        let node = self.writers.lock().await.append_local(
            crate::encoding::OplogMessageV4 {
                timestamp,
                links,
                batch: Some(crate::types::BatchCoords { start: 0, end: 0 }),
                views: None,
                trusted: None,
                witness: None,
                approvals: None,
                optimistic: false,
                value: None,
                hash: None,
                weight_hint: None,
                drift: Some(timestamp.saturating_sub(now)),
            },
            writable,
        );
        Ok(node.is_some())
    }

    async fn all_heads_trusted(&self) -> bool {
        let heads = self.system.lock().await.heads.clone();
        if heads.is_empty() {
            return false;
        }
        for head in heads {
            if !self.is_trusted(&head.key).await {
                return false;
            }
        }
        true
    }

    async fn flushes_behind(&self) -> Result<u64> {
        let cached = self.lock_seeds().ack_flushes;
        let ack_flushes = if cached == -1 {
            let latest = self.writers.lock().await.latest_local_oplog().await?;
            let value = latest
                .as_ref()
                .and_then(|oplog| match oplog {
                    crate::encoding::DecodedOplog::Mapped(m) => {
                        m.views.as_ref().map(|views| views.flushes)
                    }
                    crate::encoding::DecodedOplog::V4(m) => {
                        m.views.as_ref().map(|views| views.flushes)
                    }
                })
                .unwrap_or_else(|| self.flushes());
            self.lock_seeds().ack_flushes = value as i64;
            value as i64
        } else {
            cached
        };
        Ok(self.flushes().saturating_sub(ack_flushes.max(0) as u64))
    }

    /// `_flushLocal`.
    async fn flush_local(&self) -> Result<()> {
        let mut local_budget = CooperativeBudget::new();
        while !self.is_interrupting() && self.bump_pending_writers(true).await? {
            local_budget.checkpoint().await;
        }

        let views = {
            let seeds = self.lock_seeds();
            Views {
                flushes: seeds.local_flushes,
                system: crate::encoding::ExternalBatch {
                    key: *self.system_core.key(),
                    start: seeds.local_system_start,
                    length: seeds.local_system_length,
                },
                view: Some(crate::encoding::ExternalBatch {
                    key: *self.view_core.key(),
                    start: seeds.local_view_start,
                    length: seeds.local_view_length,
                }),
            }
        };

        let trusted = self
            .trusted
            .most_recent_trusted(self.working_view.view(), None)
            .await
            .and_then(|head| head.link());
        let flushed = self
            .writers
            .lock()
            .await
            .flush_local(views, trusted)
            .await?;

        let (flushes, system_length_now, view_length_now) = {
            let system = self.system.lock().await;
            (
                system.flushes,
                self.system_core.length(),
                self.view_core.length(),
            )
        };
        let mut seeds = self.lock_seeds();
        if flushed {
            seeds.ack_flushes = seeds.local_flushes as i64;
        }
        seeds.local_system_start = system_length_now;
        seeds.local_system_length = 0;
        seeds.local_flushes = flushes;
        seeds.local_view_start = view_length_now;
        seeds.local_view_length = 0;
        Ok(())
    }

    /// `_update(changes, fastForward)`.
    async fn update_view(
        &self,
        changes: Option<&mut UpdateChanges>,
        fast_forward: bool,
    ) -> Result<()> {
        self.needs_update.store(false, Ordering::Release);
        let head = self.working_view.bee().head().unwrap_or(BeeHead {
            key: self.working_view.bee().key(),
            length: 0,
        });
        self.view.bee().move_to(head).await?;

        let Some(changes) = changes else {
            return Ok(());
        };
        let system_head = self.system.lock().await.bee.head();
        let finalised = changes.finalise(
            head_of(self.view.bee().head()),
            head_of(system_head),
            self.flushes(),
            fast_forward,
        );
        self.handlers.update(self.view.view(), &finalised).await;
        Ok(())
    }

    /// `_storeBoot`.
    async fn store_boot(&self) -> Result<()> {
        let previous_drain = self.lock_seeds().previous_drain;
        self.local
            .set_user_data(
                "autobee/previous-drain",
                Some(&crate::encoding::encode_previous_drain(previous_drain)),
            )
            .await?;

        let boot = {
            let system = self.system.lock().await;
            system.boot_record()
        };
        if let Some(boot) = boot {
            let link = Link {
                key: boot.key,
                length: boot.length,
            };
            self.local
                .set_user_data(
                    "autobee/head",
                    Some(&crate::encoding::encode_boot_record(&link)),
                )
                .await?;
        }
        Ok(())
    }

    /// `setAcking`.
    pub fn set_acking(&self, acking: bool) {
        self.lock_seeds().acking = acking;
        if acking {
            self.bump_soon();
        }
    }

    async fn update_acking(&self) {
        if self.is_interrupting() {
            return;
        }
        let trusted = self.is_local_trusted().await;
        self.set_acking(trusted);
    }

    pub async fn is_local_trusted(&self) -> bool {
        self.is_trusted(&self.local_key).await
    }

    async fn is_trusted(&self, key: &Key) -> bool {
        let genesis = {
            let system = self.system.lock().await;
            Genesis {
                is_genesis: system.is_genesis(),
                key: &self.key,
                indexers: &[],
            }
        };
        self.trusted
            .is_trusted(key, Some(self.working_view.view()), genesis)
            .await
    }

    pub async fn refresh_wakeup_writers(&self) {
        let links = self.writers.lock().await.wakeup_writers();
        *self
            .wake_host
            .links
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = links;
    }

    /// `append(values, { optimistic })`.
    pub async fn append(&self, values: Vec<bytes::Bytes>, optimistic: bool) -> Result<()> {
        if self.closed.load(Ordering::Acquire) {
            return Err(std::io::Error::other("Autobee closed").into());
        }
        self.stats.appends.fetch_add(1, Ordering::Relaxed);

        if !optimistic
            && self
                .writers
                .lock()
                .await
                .get(&self.local_key)
                .is_some_and(|writer| writer.is_removed)
        {
            return Err(std::io::Error::other("Not writable").into());
        }

        let (links, hash, timestamp) = {
            let system = self.system.lock().await;
            (
                system.get_links(Some(&self.local_key)),
                system.hash,
                system.timestamp,
            )
        };
        let now = self.handlers.now();
        let timestamp = timestamp.max(now);
        let drift = timestamp - now;

        let witness = {
            let system = self.system.lock().await;
            let record = system.get(&self.local_key, false, None).await?;
            match record {
                Some(record) => {
                    let current = crate::witness::current_weight(Some(&crate::witness::Standing {
                        weight: record.weight as i64,
                        max_weight: record.max_weight as i64,
                        is_genesis: record.is_genesis,
                    }));
                    match system.grant_hint(&self.local_key).await? {
                        Some(hint) if hint.weight as i64 > current => {
                            Some(crate::encoding::GrantWitness {
                                weight: hint.weight,
                                link: Link {
                                    key: hint.key,
                                    length: hint.length,
                                },
                            })
                        }
                        _ => None,
                    }
                }
                None => None,
            }
        };

        let approvals = if optimistic {
            None
        } else {
            self.collect_approvals().await?
        };

        let mut writers = self.writers.lock().await;
        let writable = writers.writable;
        let count = values.len() as u64;
        for (index, value) in values.into_iter().enumerate() {
            let links = if index == 0 {
                links.clone()
            } else {
                Vec::new()
            };
            let node = writers.append_local(
                crate::encoding::OplogMessageV4 {
                    timestamp,
                    links,
                    batch: Some(crate::types::BatchCoords {
                        start: index as u64,
                        end: count - 1 - index as u64,
                    }),
                    views: None,
                    trusted: None,
                    witness: if index == 0 { witness.clone() } else { None },
                    approvals: if index == 0 { approvals.clone() } else { None },
                    optimistic,
                    value: Some(value),
                    hash: if index == 0 { hash } else { None },
                    weight_hint: None,
                    drift: (drift > 0).then_some(drift),
                },
                writable,
            );
            if node.is_none() {
                return Err(std::io::Error::other("Autobee closed").into());
            }
        }
        drop(writers);

        self.update().await
    }

    /// Simulates applying `values` as a local batch against an isolated
    /// in-memory overlay of the current view, without appending to `local`,
    /// mutating `view` or `working_view`, or changing system writer state.
    ///
    /// The overlay starts at the real view core key, including on an empty
    /// view. After a handler flushes, the overlay writes its root to an
    /// isolated scratch core, so `view.key()` then refers to that scratch core.
    ///
    /// Returns:
    /// - `Ok(true)` if the apply handler mutated the overlay view cleanly,
    /// - `Ok(false)` if the batch produced zero view mutations or the real
    ///   drain would defer or skip it,
    /// - `Err(_)` if the session is closed, not writable (when `!optimistic`),
    ///   or the apply handler returned an error or called `host.interrupt`.
    pub async fn dry_run(&self, values: Vec<bytes::Bytes>, optimistic: bool) -> Result<bool> {
        Box::pin(self.dry_run_inner(values, optimistic)).await
    }

    async fn dry_run_inner(&self, values: Vec<bytes::Bytes>, optimistic: bool) -> Result<bool> {
        if self.closed.load(Ordering::Acquire) {
            return Err(std::io::Error::other("Autobee closed").into());
        }

        let (base_length, writable, is_added, is_removed, referrals, pending_len) = {
            let writers = self.writers.lock().await;
            let local_writer = writers.get(&self.local_key);
            let next_length = local_writer
                .map(crate::writers::Writer::next_append_length)
                .unwrap_or_else(|| self.local.length() + 1);
            (
                next_length,
                writers.writable,
                local_writer.is_some_and(|writer| writer.is_added),
                local_writer.is_some_and(|writer| writer.is_removed),
                writers.has_referrals(&self.local_key),
                local_writer.map_or(0, crate::writers::Writer::pending_len),
            )
        };
        if !optimistic && !writable {
            return Err(std::io::Error::other("Not writable").into());
        }
        if values.is_empty() {
            return Ok(false);
        }

        let effective_optimistic = optimistic && !writable;
        let (links, hash, system_timestamp, weight, is_genesis, can_apply) = {
            let system = self.system.lock().await;
            let links = system.get_links(Some(&self.local_key));
            let hash = system.hash;
            let timestamp = system.timestamp;
            let is_genesis = system.is_genesis();
            let can_apply = system
                .can_apply(&self.local_key, effective_optimistic)
                .await?
                || (self.local_key == self.key && base_length == 1);
            let weight = match system.get(&self.local_key, false, None).await? {
                Some(record) => crate::witness::current_weight(Some(&crate::witness::Standing {
                    weight: record.weight as i64,
                    max_weight: record.max_weight as i64,
                    is_genesis: record.is_genesis,
                })),
                None if self.local_key == self.key => self.handlers.bootstrap_weight() as i64,
                None => 0,
            };
            (links, hash, timestamp, weight, is_genesis, can_apply)
        };

        let now = self.handlers.now();
        let timestamp = system_timestamp.max(now);
        let drift = timestamp.saturating_sub(now);
        let drain_drift = timestamp.saturating_sub(wall_clock());
        let pending_total = pending_len.saturating_add(values.len());
        let drain_optimistic = self.handlers.optimistic() && effective_optimistic;
        if drain_drift > crate::writers::MAX_FORWARD_TIME_DRIFT
            || (effective_optimistic
                && (is_genesis
                    || (!is_added
                        && pending_total as u64 >= crate::writers::BATCH_OPTIMISTIC_SANITY)))
            || !(drain_optimistic || is_added || (is_removed && referrals))
            || !can_apply
        {
            return Ok(false);
        }
        let count = values.len() as u64;

        let batch: Vec<Node> = values
            .into_iter()
            .enumerate()
            .map(|(index, value)| Node {
                core: None,
                key: self.local_key,
                length: base_length + index as u64,
                weight,
                version: crate::constants::OPLOG_VERSION,
                timestamp,
                links: if index == 0 {
                    links.clone()
                } else {
                    Vec::new()
                },
                batch: crate::types::BatchCoords {
                    start: index as u64,
                    end: count - 1 - index as u64,
                },
                views: None,
                trusted: Vec::new(),
                witness: None,
                approvals: None,
                optimistic: effective_optimistic,
                value: Some(value),
                hash: if index == 0 { hash } else { None },
                weight_hint: 0,
                drift,
            })
            .collect();

        let user_batch: Vec<Node> = batch
            .iter()
            .filter(|node| node.value.as_ref().is_some_and(|value| !value.is_empty()))
            .cloned()
            .collect();

        let base_head = self.view.bee().head();
        let was_empty = base_head.is_none_or(|head| head.length == 0);
        // `StoreOptions` may gain fields (for example `extra_column_families`).
        #[allow(clippy::needless_update)]
        let scratch_store = hypercore::storage::Store::open_with_options(
            std::path::Path::new("autobee-dry-run"),
            hypercore::storage::StoreOptions {
                wal: false,
                memory: true,
                ..Default::default()
            },
        )?;
        let scratch_core = match Core::open(
            &scratch_store,
            hypercore::CoreOptions {
                key_pair: Some(hypercore::crypto::KeyPair::generate()),
                manifest_version: crate::constants::DEFAULT_MANIFEST_VERSION,
                ..Default::default()
            },
        ) {
            Ok(core) => core,
            Err(err) => {
                scratch_store.close();
                return Err(err.into());
            }
        };
        let scratch_session = Arc::new(scratch_core.session(true));
        let read_store = self.store.session();

        let run_result = async {
            let overlay_bee = Bee::from_session(&read_store, Arc::clone(&scratch_session)).await?;
            if let Some(head) = base_head {
                overlay_bee.move_to(head).await?;
            }
            let overlay_view = ApplyView::new(overlay_bee.clone(), self.handlers.as_ref());
            let dry_host = DryRunHost::from_base(self);
            let host = ApplyCalls::new(&dry_host, Some(&batch));
            let apply_result = overlay_view
                .apply(&user_batch, self.handlers.as_ref(), &host)
                .await;

            let outcome = match apply_result {
                Err(err) => Err(Error::from(err)),
                Ok(()) => {
                    if let Some(reason) = dry_host.take_interrupt() {
                        let message = match reason {
                            Some(reason) => format!("Apply interrupted: {reason}"),
                            None => "Apply interrupted".to_string(),
                        };
                        Err(std::io::Error::other(message).into())
                    } else if scratch_session.length() == 0 {
                        Ok(false)
                    } else if was_empty {
                        // On an empty tree, flushing a batch with zero effective ops
                        // (for example deleting a missing key) still appends an empty
                        // root block; require at least one entry to count as a mutation.
                        match overlay_bee
                            .range(hyperbee::RangeOptions {
                                limit: Some(1),
                                ..Default::default()
                            })
                            .next()
                            .await
                        {
                            Ok(Some(_)) => Ok(true),
                            Ok(None) => Ok(false),
                            Err(err) => Err(Error::from(err)),
                        }
                    } else {
                        Ok(true)
                    }
                }
            };

            let close_result = overlay_view.close(self.handlers.as_ref()).await;
            drop(overlay_view);
            drop(overlay_bee);
            match outcome {
                Ok(mutated) => {
                    close_result?;
                    Ok(mutated)
                }
                Err(err) => Err(err),
            }
        }
        .await;

        scratch_session.close();
        scratch_core.close();
        scratch_store.close();
        read_store.close().await;

        run_result
    }

    /// `_collectApprovals`.
    async fn collect_approvals(&self) -> Result<Option<Vec<crate::encoding::Approval>>> {
        let digest = {
            let system = self.system.lock().await;
            if !system.promotions.changed && !self.approval_check.load(Ordering::Acquire) {
                return Ok(None);
            }
            system.promotions.digest.clone()
        };
        if !self.writers.lock().await.writable {
            return Ok(None);
        }

        let standing = {
            let system = self.system.lock().await;
            let record = system.get(&self.local_key, false, None).await?;
            record.map_or(0, |record| {
                crate::witness::current_weight(Some(&crate::witness::Standing {
                    weight: record.weight as i64,
                    max_weight: record.max_weight as i64,
                    is_genesis: record.is_genesis,
                }))
            })
        };
        if standing <= 0 {
            return Ok(None);
        }

        {
            let mut system = self.system.lock().await;
            system.promotions.changed = false;
        }
        self.approval_check.store(false, Ordering::Release);

        let end = (standing.max(0) as usize).min(digest.len());
        if !digest[..end].iter().any(|pending| *pending) {
            return Ok(None);
        }

        let list = {
            let mut system = self.system.lock().await;
            system.list_pending_promotions().await?
        };
        // the first 32 requests this standing can serve, then `fetchApproval`
        let standing = standing as u64;
        let servable = list.into_iter().filter_map(|(key, weight)| {
            let amount = standing.min(weight);
            (amount > 0).then_some((key, amount))
        });
        let mut approvals = Vec::new();
        for (key, amount) in servable.take(32) {
            if self
                .approved_pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&key)
                .is_some_and(|approved| *approved >= amount)
            {
                continue;
            }
            let system = self.system.lock().await;
            let Some(target) = system.get(&key, false, None).await? else {
                continue;
            };
            if target.is_removed {
                continue;
            }
            if let Some(hint) = system.grant_hint(&key).await?
                && hint.weight >= amount
            {
                continue;
            }
            approvals.push(crate::encoding::Approval {
                key,
                weight: amount,
            });
        }
        if approvals.is_empty() {
            return Ok(None);
        }
        let mut approved = self
            .approved_pending
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        for approval in &approvals {
            approved.insert(approval.key, approval.weight);
        }
        Ok(Some(approvals))
    }

    /// `wakeup({ key, length })`.
    pub async fn wakeup(&self, key: Key, length: u64) -> Result<()> {
        if std::env::var_os("AUTOBEE_DEBUG").is_some() {
            eprintln!("[wakeup {:?}] {:?}:{length}", &self.id[..6], &key[..3]);
        }
        // `writers._add` adds nothing once teardown or an interrupt started
        if self.is_interrupting() {
            return Ok(());
        }
        let trusted = self.is_local_trusted().await;
        self.writers
            .lock()
            .await
            .wakeup(
                &self.store,
                &self.key,
                key,
                length,
                trusted,
                DEFAULT_MAX_UNTRUSTED_WRITERS,
            )
            .await?;
        self.update().await
    }

    /// `base.writable`: the local writer is granted and not removed. Readable without awaiting,
    /// as the JS base exposes it.
    pub fn writable(&self) -> bool {
        self.writable_flag.load(Ordering::Acquire)
    }

    /// `_teardown`: closes the sessions first, so a drain parked on a read
    /// nobody serves fails and ends, then waits for the driver and releases
    /// the view, the writers and the system.
    pub async fn close(&self) -> Result<()> {
        if self.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        self.interrupting.store(true, Ordering::Release);
        self.bump.wake.notify_one();

        if let Some(group) = self
            .group_updates
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            group.abort();
        }
        if let Some(search) = self
            .ff_search
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            // the search holds an Arc<Autobee>; nothing may keep reading after
            // the sessions close
            search.abort();
            self.lock_seeds().ff_searching = false;
        }

        self.reads.close().await;
        self.system_store.close().await;
        self.view_store.close().await;
        self.bootstrap.close();
        self.wakeup.close();

        let driver = self.driver.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(driver) = driver {
            let _ = driver.await;
        }

        let view_result = self.view.close(self.handlers.as_ref()).await;
        self.writers.lock().await.close();
        self.system.lock().await.bee.close().await;
        let working_result = self.working_view.close(self.handlers.as_ref()).await;
        self.bump.close();
        view_result?;
        working_result?;
        Ok(())
    }
}

/// The one task that drains, for callers and hints alike.
fn spawn_driver(auto: &Arc<Autobee>) {
    let weak = Arc::downgrade(auto);
    let bump = Arc::clone(&auto.bump);
    let handle = tokio::spawn(async move {
        loop {
            bump.wake.notified().await;
            let Some(auto) = weak.upgrade() else {
                return;
            };
            if !auto.drive().await {
                return;
            }
        }
    });
    *auto.driver.lock().unwrap_or_else(|e| e.into_inner()) = Some(handle);
}

impl Autobee {
    /// Drains until no bump is left; false once the driver must stop.
    async fn drive(self: &Arc<Self>) -> bool {
        loop {
            if self.closed.load(Ordering::Acquire) {
                return false;
            }
            let upto = self.bump.requested();
            // after an interrupt nothing drains again, as the reference's
            // `_draining` stays settled
            if self.is_interrupting() || self.bump.take() == 0 {
                self.bump.finish(upto, None);
                return true;
            }
            // a panic in the drain must not kill the session silently: the
            // inner task reports it as a JoinError and the base closes
            let drain = {
                let auto = Arc::clone(self);
                tokio::spawn(async move { auto.drain_inner().await })
            };
            let (err, interrupted) = match drain.await {
                Ok(Ok(())) => continue,
                Ok(Err(err)) => (err, self.is_interrupting()),
                Err(err) => (Error::from(format!("drain task failed: {err}")), false),
            };
            // `_onError`: a closing session ignores what its teardown breaks
            if self.closed.load(Ordering::Acquire) {
                return false;
            }
            self.on_error(&err);
            self.bump.finish(self.bump.requested(), Some(&err));
            if interrupted {
                return true;
            }
            self.close_soon();
            return false;
        }
    }

    /// `_onError`: records the drain failure. INTERRUPT keeps the session
    /// open with `interrupting` set; every other error closes it.
    fn on_error(&self, err: &Error) {
        let message = err.to_string();
        *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = Some(message);
    }

    /// Closes from a spawned task: `close()` awaits the driver, so the driver
    /// must not await it itself.
    fn close_soon(&self) {
        let Some(auto) = self
            .weak_self
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .upgrade()
        else {
            return;
        };
        tokio::spawn(async move {
            let _ = auto.close().await;
        });
    }
}

/// Clears `ff_searching` when the search task ends, panics or is aborted.
struct SearchingGuard(Arc<Autobee>);

impl Drop for SearchingGuard {
    fn drop(&mut self) {
        self.0.lock_seeds().ff_searching = false;
    }
}

/// `Date.now()`: the reference stamps the drain and bounds forward drift on
/// the wall clock, not on `handlers.now`, so a custom clock stays comparable
/// with the group log and with honest peers' timestamps.
fn wall_clock() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}

fn head_of(head: Option<BeeHead>) -> Option<crate::types::Head> {
    head.map(|head| crate::types::Head {
        key: Some(head.key),
        length: head.length,
    })
}

/// A light copy of the system state for the writers' reads, so the system lock
/// is not held across a batch walk that may also read it.
fn fork_system(system: &SystemBee) -> SystemBee {
    let mut copy = SystemBee::new(system.bee.clone());
    copy.view = system.view;
    copy.heads = system.heads.clone();
    copy.hash = system.hash;
    copy.version = system.version;
    copy.timestamp = system.timestamp;
    copy.flushes = system.flushes;
    copy.writers = system.writers.clone();
    copy
}

// ---------------------------------------------------------------------------
// readers

/// The oplog reader the topo and witness modules run over this session.
struct Refs<'a>(&'a Autobee);

impl crate::topo::Reader for Refs<'_> {
    type Error = Error;

    async fn history(&mut self, wait: bool) -> Result<()> {
        self.0.start_history(wait).await
    }

    async fn next_change(&mut self) -> Result<Option<Option<crate::topo::HistoryEntry>>> {
        self.0.history_next().await
    }

    async fn node(
        &mut self,
        key: &Key,
        length: u64,
        weight: i64,
        wait: bool,
        timeout: u64,
    ) -> Result<Option<Node>> {
        self.0.read_node(key, length, weight, wait, timeout).await
    }
}

impl crate::witness::Reader for Refs<'_> {
    type Error = Error;

    fn bootstrap_key(&self) -> &Key {
        &self.0.key
    }

    fn bootstrap_weight(&self) -> i64 {
        self.0.handlers.bootstrap_weight() as i64
    }

    async fn standing(&mut self, key: &Key) -> Result<Option<crate::witness::Standing>> {
        Ok(self
            .0
            .system
            .lock()
            .await
            .get(key, false, None)
            .await?
            .map(|writer| crate::witness::Standing {
                weight: writer.weight as i64,
                max_weight: writer.max_weight as i64,
                is_genesis: writer.is_genesis,
            }))
    }

    async fn oplog_node(&mut self, link: &Link) -> Result<Node> {
        // a witness anchor is a committed block; read it without touching the
        // writers lock, which `next_pending` already holds on this path
        self.0
            .read_committed_node(&link.key, link.length, 0, true, 0)
            .await?
            .ok_or_else(|| hyperbee::Error::BlockNotAvailable.into())
    }
}

impl Autobee {
    async fn start_history(&self, wait: bool) -> Result<()> {
        let system = self.system.lock().await;
        let options = hypercore::GetOptions {
            wait,
            ..Default::default()
        };
        let changes = system.bee.changes_with_options(None, 0, options).await?;
        *self.history.lock().await = Some(changes);
        Ok(())
    }

    async fn history_next(&self) -> Result<Option<Option<crate::topo::HistoryEntry>>> {
        let mut history = self.history.lock().await;
        let Some(stream) = history.as_mut() else {
            return Ok(None);
        };
        let Some(change) = stream.next().await? else {
            return Ok(None);
        };
        let undo = change
            .tail
            .map_or(crate::types::EMPTY_HEAD, |head| crate::types::Head {
                key: Some(head.key),
                length: head.length,
            });
        let mut legacy = false;
        let mut oplogs = Vec::new();
        let mut candidates = Vec::new();
        for block in change.batch {
            for entry in block.keys {
                if entry.key.as_ref() == b"\0\0info" {
                    legacy = true;
                }
                if entry.key.first() != Some(&1) {
                    continue;
                }
                let Some(value) = entry.value else {
                    return Err(hyperbee::Error::Message("system writer is not inline").into());
                };
                let writer = crate::system::decode_writer(&entry.key, value)?;
                if writer.length == 0 {
                    continue;
                }
                let item = crate::types::Change {
                    undo: Some(undo),
                    oplog: crate::types::WeightedLink {
                        key: writer.key,
                        length: writer.length,
                        weight: writer.weight as i64,
                        timestamp: writer.timestamp,
                    },
                };
                if writer.is_oplog {
                    oplogs.push(item);
                } else {
                    candidates.push(item);
                }
            }
        }
        let refs = if oplogs.is_empty() && legacy {
            candidates
        } else {
            oplogs
        };
        if refs.is_empty() && !legacy {
            return Err(hyperbee::Error::Message("system change has no oplog").into());
        }
        Ok(Some(Some(crate::topo::HistoryEntry { legacy, refs })))
    }

    async fn read_node(
        &self,
        key: &Key,
        length: u64,
        weight: i64,
        wait: bool,
        timeout: u64,
    ) -> Result<Option<Node>> {
        if length == 0 {
            return Ok(None);
        }
        if *key == self.local_key {
            let writers = self.writers.lock().await;
            if let Some(writer) = writers.get(key)
                && length > writer.core.length()
            {
                // `getLocalBatch`: a local block past the core is a pending node
                // or nothing; no peer can serve a block only we can write
                let Some(mut node) = writer.pending_node(length) else {
                    return Err(std::io::Error::other(format!(
                        "No local nodes: looking for {length}, found {}",
                        writer.core.length()
                    ))
                    .into());
                };
                node.weight = weight;
                return Ok(Some(node));
            }
        }
        self.read_committed_node(key, length, weight, wait, timeout)
            .await
    }

    /// Reads a flushed oplog block. Never takes the writers lock, so the
    /// witness reader can use it while `next_pending` holds that lock.
    async fn read_committed_node(
        &self,
        key: &Key,
        length: u64,
        weight: i64,
        wait: bool,
        timeout: u64,
    ) -> Result<Option<Node>> {
        if length == 0 {
            return Ok(None);
        }
        let core = self.reads.get(GetOptions::key(*key)).await?;
        let options = hypercore::GetOptions {
            wait,
            timeout: (timeout > 0).then(|| std::time::Duration::from_millis(timeout)),
            ..Default::default()
        };
        let block = core.get(length - 1, options).await;
        let result = match block {
            Ok(Some(block)) => {
                let oplog = crate::encoding::decode_oplog(block)?;
                let reader = std::sync::Arc::new(core.core().clone());
                Some(Node::from_oplog(
                    *key,
                    length,
                    weight,
                    &oplog,
                    Some(crate::types::WriterRef((*reader).clone())),
                ))
            }
            Ok(None) => None,
            Err(err) => {
                core.close();
                return Err(err.into());
            }
        };
        core.close();
        Ok(result)
    }
}

impl crate::apply_calls::Auto for Autobee {
    fn id(&self) -> Option<&str> {
        Some(&self.id)
    }

    fn key(&self) -> Key {
        self.key
    }

    fn discovery_key(&self) -> Option<Key> {
        Some(*self.bootstrap.discovery_key())
    }

    fn name(&self) -> Option<&str> {
        None
    }

    fn flushes(&self) -> u64 {
        self.flushes.load(Ordering::Acquire)
    }

    fn is_genesis(&self) -> bool {
        self.genesis.load(Ordering::Acquire)
    }

    fn add_writer<'a>(
        &'a self,
        key: Key,
        opts: crate::apply_calls::SystemAddWriter,
    ) -> crate::apply_calls::BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.system
                .lock()
                .await
                .add_writer(
                    key,
                    crate::system::AddWriterOptions {
                        weight: opts.weight,
                        is_genesis: opts.is_genesis,
                        coord: opts.coord,
                        carrier: opts.carrier,
                        ..Default::default()
                    },
                )
                .await?;
            Ok(())
        })
    }

    fn remove_writer<'a>(&'a self, key: Key) -> crate::apply_calls::BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            // `apply-calls.js` forgets first: a writer removed here must not stay trusted for fast-forward,
            // and the forget holds even if the system write fails.
            self.trusted.forget(&key);
            self.system.lock().await.remove_writer(key, 0).await?;
            Ok(())
        })
    }

    fn interrupt(&self, reason: Option<&str>) {
        *self.interrupted.lock().unwrap_or_else(|e| e.into_inner()) = reason.map(str::to_owned);
        self.interrupting.store(true, Ordering::Release);
    }

    fn create_anchor<'a>(
        &'a self,
        key: Key,
        length: u64,
    ) -> crate::apply_calls::BoxFuture<'a, Result<Link>> {
        Box::pin(async move { self.create_anchor(key, length).await })
    }
}

/// Isolated apply host for [`Autobee::dry_run`]. Exposes read-only metadata
/// from the session while turning writer grants, revocations, anchors, and
/// interrupts into side-effect-free operations.
struct DryRunHost {
    id: String,
    key: Key,
    discovery_key: Key,
    flushes: u64,
    genesis: bool,
    interrupted: StdMutex<Option<Option<String>>>,
}

impl DryRunHost {
    fn from_base(base: &Autobee) -> Self {
        Self {
            id: base.id.clone(),
            key: base.key,
            discovery_key: *base.bootstrap.discovery_key(),
            flushes: base.flushes(),
            genesis: base.is_genesis(),
            interrupted: StdMutex::new(None),
        }
    }

    fn take_interrupt(&self) -> Option<Option<String>> {
        self.interrupted
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
    }
}

impl crate::apply_calls::Auto for DryRunHost {
    fn id(&self) -> Option<&str> {
        Some(&self.id)
    }

    fn key(&self) -> Key {
        self.key
    }

    fn discovery_key(&self) -> Option<Key> {
        Some(self.discovery_key)
    }

    fn name(&self) -> Option<&str> {
        None
    }

    fn flushes(&self) -> u64 {
        self.flushes
    }

    fn is_genesis(&self) -> bool {
        self.genesis
    }

    fn add_writer<'a>(
        &'a self,
        _key: Key,
        _opts: crate::apply_calls::SystemAddWriter,
    ) -> crate::apply_calls::BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn remove_writer<'a>(&'a self, _key: Key) -> crate::apply_calls::BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn interrupt(&self, reason: Option<&str>) {
        *self.interrupted.lock().unwrap_or_else(|e| e.into_inner()) =
            Some(reason.map(str::to_owned));
    }

    fn create_anchor<'a>(
        &'a self,
        key: Key,
        length: u64,
    ) -> crate::apply_calls::BoxFuture<'a, Result<Link>> {
        Box::pin(async move { Ok(Link { key, length }) })
    }
}

impl Host for Autobee {
    fn open_core(&self, key: Key) -> crate::fast_forward::BoxFuture<'_, Option<Arc<Session>>> {
        Box::pin(async move {
            self.reads
                .get(GetOptions::key(key))
                .await
                .ok()
                .map(Arc::new)
        })
    }

    fn read_oplog(
        &self,
        core: Arc<Session>,
        length: u64,
        timeout: u64,
    ) -> crate::fast_forward::BoxFuture<'_, Option<Node>> {
        Box::pin(async move {
            if length == 0 {
                return None;
            }
            let options = hypercore::GetOptions {
                wait: true,
                timeout: (timeout > 0).then(|| std::time::Duration::from_millis(timeout)),
                ..Default::default()
            };
            let block = core.get(length - 1, options).await.ok()??;
            let oplog = crate::encoding::decode_oplog(block).ok()?;
            Some(Node::from_oplog(
                *core.key(),
                length,
                0,
                &oplog,
                Some(crate::types::WriterRef(core.core().clone())),
            ))
        })
    }

    fn open_view(
        &self,
        head: crate::types::Head,
        timeout: u64,
    ) -> crate::fast_forward::BoxFuture<'_, Option<Bee>> {
        Box::pin(async move {
            let key = head.key?;
            let timeout = std::time::Duration::from_millis(if timeout == 0 {
                FastForward::DEFAULT_TIMEOUT
            } else {
                timeout
            });
            let bee = tokio::time::timeout(
                timeout,
                self.view.bee().checkout(BeeHead {
                    key,
                    length: head.length,
                }),
            )
            .await
            .ok()?
            .ok()?;
            // JS `openView(head, { timeout })`: every read the app's hooks make
            // on this checkout is bounded by the same timeout
            bee.set_default_read_options(hypercore::GetOptions {
                timeout: Some(timeout),
                ..Default::default()
            });
            Some(self.handlers.open(bee))
        })
    }

    fn close_view(&self, view: Bee) -> crate::fast_forward::BoxFuture<'_, ()> {
        Box::pin(async move {
            let _ = self.handlers.close(&view).await;
        })
    }

    fn is_trusted(&self, key: Key) -> crate::fast_forward::BoxFuture<'_, bool> {
        Box::pin(async move { Autobee::is_trusted(self, &key).await })
    }

    fn most_recent_trusted(
        &self,
        view: Bee,
    ) -> crate::fast_forward::BoxFuture<'_, Option<crate::types::Head>> {
        Box::pin(async move {
            self.trusted
                .most_recent_trusted(&view, Some(self.working_view.view()))
                .await
        })
    }

    fn should_reindex(
        &self,
        key: Key,
        length: u64,
        timeout: u64,
    ) -> crate::fast_forward::BoxFuture<'_, bool> {
        Box::pin(async move {
            // every autobee core this crate opens uses manifest version 3, so a
            // core that needs reindexing is legacy storage, which is refused
            // here; an unfetchable manifest is `unknown` (JS passes
            // `{ unknown: true }`) and fails the candidate closed
            let Ok(core) = self.reads.get(GetOptions::key(key)).await else {
                return true;
            };
            let mut manifest = core.manifest();
            if manifest.is_none() && length > 0 {
                let options = hypercore::GetOptions {
                    wait: true,
                    timeout: (timeout > 0).then(|| std::time::Duration::from_millis(timeout)),
                    ..Default::default()
                };
                let _ = core.get(length - 1, options).await;
                manifest = core.manifest();
            }
            core.close();
            let Some(manifest) = manifest else {
                return true;
            };
            manifest.version < crate::constants::DEFAULT_MANIFEST_VERSION && manifest.version > 1
        })
    }

    fn system_flushes(&self) -> u64 {
        self.flushes.load(Ordering::Acquire)
    }

    fn local_key(&self) -> Key {
        self.local_key
    }

    fn conservative(&self) -> bool {
        self.conservative
    }

    fn forwarding(&self) -> bool {
        let seeds = self.lock_seeds();
        seeds.fast_forwarding || seeds.fast_forward_to.is_some()
    }

    fn open_system(&self) -> crate::fast_forward::BoxFuture<'_, Option<SystemBee>> {
        Box::pin(async move {
            let store = self.store.namespace("reboot");
            let session = store
                .get(GetOptions {
                    name: Some(format!("autobee/{}/view/system", self.id).into_bytes()),
                    manifest_version: Some(crate::constants::DEFAULT_MANIFEST_VERSION),
                    inflight_range: Some((256, 512)),
                    ..Default::default()
                })
                .await
                .ok()?;
            let bee = Bee::from_session(&store, Arc::new(session)).await.ok()?;
            Some(SystemBee::new(bee))
        })
    }

    fn warmup(
        &self,
        view: Bee,
        requests: hypercore::RequestBag,
    ) -> Option<crate::fast_forward::BoxFuture<'static, Result<(), ()>>> {
        self.handlers
            .warmup(view, requests)
            .map(|future| -> crate::fast_forward::BoxFuture<'static, Result<(), ()>> { future })
    }

    fn core_length(
        &self,
        core: Arc<Session>,
        _timeout: u64,
    ) -> crate::fast_forward::BoxFuture<'_, u64> {
        Box::pin(async move { core.length() })
    }
}

impl Autobee {
    async fn create_anchor(&self, key: Key, length: u64) -> Result<Link> {
        let node = self
            .applying
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .and_then(|nodes| {
                nodes
                    .iter()
                    .rev()
                    .find(|node| node.key == key && node.length == length)
            })
            .cloned()
            .ok_or_else(|| std::io::Error::other("Anchor node is not in system"))?;
        {
            let system = self.system.lock().await;
            if system
                .get(&key, true, None)
                .await?
                .is_none_or(|info| info.length < length)
            {
                return Err(std::io::Error::other("Anchor node is not in system").into());
            }
        }

        let mut data = [0u8; 40];
        data[..32].copy_from_slice(&key);
        data[32..].copy_from_slice(&length.to_le_bytes());
        let namespace = hypercore::crypto::hash(&[&data]);
        let manifest_data = compact_encoding::encode(&crate::encoding::ManifestData {
            version: 0,
            legacy_blocks: None,
            namespace: Some(namespace),
        });
        let link = Link { key, length };
        let mut oplog = if node.version <= crate::constants::LEGACY_OPLOG_VERSION {
            crate::encoding::Oplog::V2(crate::encoding::OplogMessageV2 {
                node: crate::encoding::schema::autobase_compat::Node {
                    heads: vec![crate::encoding::Checkout { key, length }],
                    batch: 1,
                    value: None,
                },
                checkpoint: None,
                digest: None,
                optimistic: false,
                trace: None,
            })
        } else {
            crate::encoding::Oplog::V4(crate::encoding::OplogMessageV4 {
                timestamp: 0,
                links: vec![link],
                batch: None,
                views: None,
                trusted: None,
                witness: None,
                approvals: None,
                optimistic: false,
                value: None,
                hash: None,
                weight_hint: None,
                drift: None,
            })
        };
        let block = crate::encoding::encode_oplog(&mut oplog);
        let root = hypercore::Node {
            index: 0,
            size: block.len() as u64,
            hash: hypercore::crypto::data_hash(&block),
        };
        let manifest = hypercore::Manifest {
            version: 2,
            hash: hypercore::messages::HashAlgo::Blake2b,
            allow_patch: false,
            quorum: 0,
            signers: vec![],
            prologue: Some(hypercore::messages::Prologue {
                hash: hypercore::crypto::tree_hash(&[root]),
                length: 1,
            }),
            linked: None,
            user_data: Some(manifest_data),
        };
        let core = self
            .store
            .get(GetOptions {
                manifest: Some(manifest),
                inactive: true,
                ..Default::default()
            })
            .await?;
        let append = if core.length() == 0 {
            core.append_with(
                &[block],
                hypercore::core::AppendOptions {
                    writable: true,
                    max_length: Some(1),
                },
            )
            .await
            .map(|_| ())
        } else {
            Ok(())
        };
        let result = Link {
            key: *core.key(),
            length: core.length(),
        };
        core.close();
        append?;
        self.system.lock().await.add_anchor(result.key);
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU64;

    use bytes::Bytes;

    use crate::apply_calls::ApplyCalls;
    use crate::apply_calls::BoxFuture;
    use crate::updates::Changes;

    struct TestHandler {
        clock: AtomicU64,
        fail_once: AtomicBool,
        panic_once: AtomicBool,
        interrupt_once: AtomicBool,
        /// `is_trusted` panics once for this key; every asked key is recorded.
        panic_trust: StdMutex<Option<Key>>,
        asked: StdMutex<Vec<Key>>,
        bootstrap_weight: u64,
        fast_forward: bool,
    }

    impl TestHandler {
        fn new(clock: u64) -> Arc<Self> {
            Arc::new(Self {
                clock: AtomicU64::new(clock),
                fail_once: AtomicBool::new(false),
                panic_once: AtomicBool::new(false),
                interrupt_once: AtomicBool::new(false),
                panic_trust: StdMutex::new(None),
                asked: StdMutex::new(Vec::new()),
                bootstrap_weight: 2,
                fast_forward: false,
            })
        }
    }

    impl Handlers for TestHandler {
        fn apply<'a, 'b>(
            &'a self,
            _nodes: &'a [Node],
            _view: &'a Bee,
            host: &'a ApplyCalls<'a, 'b>,
        ) -> BoxFuture<'a, crate::apply_calls::Result<()>> {
            Box::pin(async move {
                if self.panic_once.swap(false, Ordering::AcqRel) {
                    panic!("handler panic");
                }
                if self.interrupt_once.swap(false, Ordering::AcqRel) {
                    host.interrupt(Some("stop"));
                    return Ok(());
                }
                if self.fail_once.swap(false, Ordering::AcqRel) {
                    return Err(crate::apply_calls::Error::from(
                        Box::new(std::io::Error::other("handler failed"))
                            as Box<dyn std::error::Error + Send + Sync>,
                    ));
                }
                Ok(())
            })
        }

        fn update<'a>(&'a self, _view: &'a Bee, _changes: &'a Changes) -> BoxFuture<'a, ()> {
            Box::pin(async {})
        }

        fn now(&self) -> u64 {
            self.clock.load(Ordering::Acquire)
        }

        fn fast_forward(&self) -> Option<crate::apply_view::FastForwardOptions> {
            self.fast_forward
                .then(crate::apply_view::FastForwardOptions::default)
        }

        fn bootstrap_weight(&self) -> u64 {
            self.bootstrap_weight
        }

        fn is_trusted<'a>(
            &'a self,
            key: &'a Key,
            _reference: Option<&'a Bee>,
        ) -> BoxFuture<'a, bool> {
            Box::pin(async move {
                self.asked.lock().unwrap().push(*key);
                let mut panic_trust = self.panic_trust.lock().unwrap();
                if *panic_trust == Some(*key) {
                    *panic_trust = None;
                    drop(panic_trust);
                    panic!("trust hook panic");
                }
                true
            })
        }
    }

    async fn open(store: &Corestore, handler: Arc<TestHandler>) -> Arc<Autobee> {
        Autobee::open(store, None, handler as Arc<dyn Handlers>)
            .await
            .expect("open")
    }

    /// The reference resets the counter to "one more pass" in a `finally` while
    /// a core event may bump on another worker; an update that landed between
    /// the pass and the reset must survive.
    #[test]
    fn a_bump_racing_a_drain_pass_is_not_lost() {
        let bump = Bump::default();
        bump.bump();
        assert_eq!(bump.take(), 1, "the pass starts with one pending bump");
        bump.bump();
        bump.bump();
        bump.keep_one();
        assert_eq!(bump.take(), 1, "a bump that landed mid-pass survives");
        bump.keep_one();
        assert_eq!(bump.take(), 0);
    }

    /// A handler error leaves `apply_batch` half done on the dirty in-memory
    /// system; resuming would chain `advance_hash` twice and persist a system
    /// no JS peer can reconcile. The reference closes instead of resetting.
    #[tokio::test]
    async fn drain_error_closes_the_base_and_persists_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let store = Corestore::open_with_primary_key(dir.path(), [31; 32]).unwrap();
        let handler = TestHandler::new(1_000);
        handler.fail_once.store(true, Ordering::Release);
        let db = open(&store, Arc::clone(&handler)).await;
        let key = db.key;

        let _ = db.append(vec![Bytes::from_static(b"lost")], false).await;
        let closed = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !db.closed.load(Ordering::Acquire) {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await;
        assert!(closed.is_ok(), "the base closes on a handler error");
        assert!(db.last_error().is_some(), "the error is recorded");
        assert_eq!(db.flushes(), 0, "no system flush was persisted");
        assert_eq!(db.local.length(), 0, "no oplog block was persisted");

        let err = db
            .append(vec![Bytes::from_static(b"after")], false)
            .await
            .expect_err("a closed base refuses appends");
        assert!(err.to_string().contains("Autobee closed"));

        // reopening the same store sees none of the failed batch
        let reopened = Autobee::open(&store, Some(key), Arc::clone(&handler) as Arc<dyn Handlers>)
            .await
            .expect("reopen");
        assert_eq!(reopened.flushes(), 0);
        assert!(
            reopened
                .working_view
                .bee()
                .head()
                .is_none_or(|h| h.length == 0)
        );
        reopened.close().await.unwrap();
    }

    /// `prepareBatch` used to skip `system.undo` when the reordered change's
    /// tail is the empty head (`key: null`), moving only the working view and
    /// leaving heads/hash/flushes at the old system. It must reset the system
    /// to its own local core, as `open` boots it.
    #[tokio::test]
    async fn undo_to_the_empty_head_resets_the_system() {
        let dir = tempfile::tempdir().unwrap();
        let store = Corestore::open_with_primary_key(dir.path(), [32; 32]).unwrap();
        let mut handler = TestHandler::new(2_000);
        // a zero bootstrap weight lets an older foreign block sort first
        Arc::get_mut(&mut handler).unwrap().bootstrap_weight = 0;
        let db = open(&store, Arc::clone(&handler)).await;

        db.append(vec![Bytes::from_static(b"first")], false)
            .await
            .expect("append");
        assert_eq!(db.flushes(), 1, "one system flush to undo");

        let node = Node {
            core: None,
            key: [9; 32],
            length: 1,
            weight: 0,
            version: 4,
            timestamp: 1_000,
            links: Vec::new(),
            batch: crate::types::BatchCoords { start: 0, end: 0 },
            views: None,
            trusted: Vec::new(),
            witness: None,
            approvals: None,
            optimistic: false,
            value: Some(Bytes::from_static(b"older")),
            hash: None,
            weight_hint: 0,
            drift: 0,
        };
        let sort = db.prepare_batch(&[node]).await.expect("prepare");
        assert_eq!(db.stats.undos.load(Ordering::Acquire), 1, "an undo ran");
        assert_eq!(db.flushes(), 0, "the system reset to the empty head");
        assert!(
            db.system
                .lock()
                .await
                .bee
                .head()
                .is_none_or(|h| h.length == 0)
        );
        assert!(db.genesis.load(Ordering::Acquire));
        assert_eq!(sort.view.map(|head| head.length), Some(0));
        db.close().await.unwrap();
    }

    /// A system flush re-adds the local writer in the same batch; the changed
    /// loop must refresh its membership before the next local flush reads
    /// `writable` (JS `writers.add` calls `updateLocalState`).
    #[tokio::test]
    async fn a_readded_local_writer_is_writable_inline() {
        let dir = tempfile::tempdir().unwrap();
        let store = Corestore::open_with_primary_key(dir.path(), [33; 32]).unwrap();
        let db = open(&store, TestHandler::new(1_000)).await;
        assert!(db.writable(), "the founder is writable before any batch");
        {
            let mut writers = db.writers.lock().await;
            let writer = writers.get_mut(&db.local_key).expect("local writer");
            writer.is_removed = true;
            writers.writable = false;
        }

        let node = Node {
            core: None,
            key: [8; 32],
            length: 1,
            weight: 1,
            version: 4,
            timestamp: 1,
            links: Vec::new(),
            batch: crate::types::BatchCoords { start: 0, end: 0 },
            views: None,
            trusted: Vec::new(),
            witness: None,
            // the batch carries an approval that re-adds the local writer
            approvals: Some(vec![crate::encoding::Approval {
                key: db.local_key,
                weight: 1,
            }]),
            optimistic: false,
            value: None,
            hash: None,
            weight_hint: 0,
            drift: 0,
        };
        db.apply_batch(&[node], false).await.expect("apply");
        assert!(
            db.writers.lock().await.writable,
            "the re-added local writer is writable without waiting for refresh"
        );
        assert!(
            db.writable(),
            "the synchronous flag follows the writers lock"
        );
        db.close().await.unwrap();
    }

    /// An unfetchable manifest is `unknown`, not "no reindex": the candidate
    /// must fail closed instead of landing on a system that cannot be read.
    #[tokio::test]
    async fn should_reindex_fails_closed_on_an_unknown_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let store = Corestore::open_with_primary_key(dir.path(), [34; 32]).unwrap();
        let db = open(&store, TestHandler::new(1_000)).await;
        let should = crate::fast_forward::Host::should_reindex(&*db, [7; 32], 5, 50).await;
        assert!(should, "a manifest that cannot be fetched is unknown");
        db.close().await.unwrap();
    }

    /// The spawned fast-forward search holds an `Arc<Autobee>` and reads
    /// sessions; `close` must abort it rather than leave it searching a closed
    /// store.
    #[tokio::test]
    async fn close_aborts_a_running_fast_forward_search() {
        let dir = tempfile::tempdir().unwrap();
        let store = Corestore::open_with_primary_key(dir.path(), [35; 32]).unwrap();
        let mut handler = TestHandler::new(1_000);
        Arc::get_mut(&mut handler).unwrap().fast_forward = true;
        let db = open(&store, handler).await;
        db.queue_fast_forward(&[Link {
            key: [5; 32],
            length: 3,
        }]);
        assert!(
            db.ff_search
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_some(),
            "the search task is tracked"
        );
        db.close().await.unwrap();
        assert!(
            db.ff_search
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_none(),
            "close aborts and drops the search task"
        );
        assert!(!db.lock_seeds().ff_searching);
    }

    /// `_flushesBehind` reads the flush count from the last local oplog record;
    /// a version 3 (mapped) record carries `views` too, so it must not fall
    /// back to the *current* flush count and report zero behind.
    #[tokio::test]
    async fn flushes_behind_reads_mapped_oplog_views() {
        let dir = tempfile::tempdir().unwrap();
        let store = Corestore::open_with_primary_key(dir.path(), [36; 32]).unwrap();
        let db = open(&store, TestHandler::new(1_000)).await;
        db.append(vec![Bytes::from_static(b"first")], false)
            .await
            .expect("append");
        assert_eq!(db.flushes(), 1);

        let mut oplog = crate::encoding::Oplog::V3(crate::encoding::OplogMessageV3 {
            timestamp: 2,
            links: Vec::new(),
            batch: None,
            views: Some(crate::types::Views {
                flushes: 0,
                system: crate::encoding::ExternalBatch {
                    key: *db.system_core.key(),
                    start: 0,
                    length: 1,
                },
                view: None,
            }),
            optimistic: false,
            value: None,
            witness: None,
            attestations: None,
            trusted: None,
        });
        db.local
            .append(&[crate::encoding::encode_oplog(&mut oplog)])
            .await
            .expect("append mapped oplog");
        db.lock_seeds().ack_flushes = -1;
        assert_eq!(
            db.flushes_behind().await.expect("flushes behind"),
            1,
            "the mapped record's views.flushes is read"
        );
        db.close().await.unwrap();
    }

    /// A panic in the drain used to kill the driver task silently; the session
    /// must close instead of sitting un-drained forever.
    #[tokio::test]
    async fn a_panicking_drain_closes_the_base() {
        let dir = tempfile::tempdir().unwrap();
        let store = Corestore::open_with_primary_key(dir.path(), [37; 32]).unwrap();
        let handler = TestHandler::new(1_000);
        let db = open(&store, Arc::clone(&handler)).await;
        let writable = db.writers.lock().await.writable;
        db.writers.lock().await.append_local(
            crate::encoding::OplogMessageV4 {
                timestamp: 1,
                links: Vec::new(),
                batch: None,
                views: None,
                trusted: None,
                witness: None,
                approvals: None,
                optimistic: false,
                value: Some(Bytes::from_static(b"boom")),
                hash: None,
                weight_hint: None,
                drift: None,
            },
            writable,
        );
        handler.panic_once.store(true, Ordering::Release);
        // only the driver runs this drain: the caller path would propagate the
        // panic into the test task instead
        db.bump_soon();
        let closed = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !db.closed.load(Ordering::Acquire) {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await;
        assert!(closed.is_ok(), "a panicking drain closes the base");
    }

    fn raw_oplog(
        timestamp: u64,
        batch: Option<crate::types::BatchCoords>,
        approvals: Option<Vec<crate::encoding::Approval>>,
        value: &'static [u8],
    ) -> crate::encoding::OplogMessageV4 {
        crate::encoding::OplogMessageV4 {
            timestamp,
            links: Vec::new(),
            batch,
            views: None,
            trusted: None,
            witness: None,
            approvals,
            optimistic: true,
            value: Some(Bytes::from_static(value)),
            hash: None,
            weight_hint: None,
            drift: None,
        }
    }

    #[tokio::test]
    async fn a_detached_local_writer_still_flushes_a_queued_append() {
        let dir = tempfile::tempdir().unwrap();
        let store = Corestore::open_with_primary_key(dir.path(), [38; 32]).unwrap();
        let db = open(&store, TestHandler::new(1_000)).await;
        let system = fork_system(&*db.system.lock().await);
        {
            let mut writers = db.writers.lock().await;
            writers.detach(&db.local_key);
            // The append lands after local selection but before the pass refreshes writers.
            writers
                .append_local(raw_oplog(1, None, None, b"queued"), true)
                .unwrap();
            writers.refresh(&system, &db.key).await.unwrap();
        }
        assert_eq!(db.local.length(), 0);
        db.update().await.unwrap();
        assert_eq!(db.local.length(), 1);
        db.close().await.unwrap();
    }

    /// Writes one oplog block to a fresh writer core of `db`'s store.
    async fn append_raw(db: &Autobee, name: &str, oplog: crate::encoding::OplogMessageV4) -> Key {
        let core = db.store.get(GetOptions::name(name)).await.unwrap();
        let mut encoded = crate::encoding::Oplog::V4(oplog);
        core.append(&[crate::encoding::encode_oplog(&mut encoded)])
            .await
            .unwrap();
        let key = *core.key();
        core.close();
        key
    }

    /// A block at seq 0 that claims `start: 1` sends topo's reorder walk to
    /// seq -1: the drain re-read the same empty batch forever. It must freeze
    /// its writer at ingestion, and a later block that sorts before it must
    /// still drain.
    #[tokio::test]
    async fn a_block_with_lying_batch_coordinates_freezes_its_writer() {
        let dir = tempfile::tempdir().unwrap();
        let store = Corestore::open_with_primary_key(dir.path(), [38; 32]).unwrap();
        let db = open(&store, TestHandler::new(1_000)).await;
        db.append(vec![Bytes::from_static(b"first")], false)
            .await
            .expect("leave genesis");

        let lying = crate::types::BatchCoords { start: 1, end: 0 };
        let hostile = append_raw(&db, "hostile", raw_oplog(2_000, Some(lying), None, b"bad")).await;
        // an older block sorts before the hostile one, so a reorder walks past it
        let honest = append_raw(&db, "honest", raw_oplog(1_500, None, None, b"good")).await;
        db.wakeup(hostile, 1).await.expect("wakeup hostile");
        tokio::time::timeout(std::time::Duration::from_secs(10), db.wakeup(honest, 1))
            .await
            .expect("the drain does not loop")
            .expect("wakeup honest");
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            db.append(vec![Bytes::from_static(b"after")], false),
        )
        .await
        .expect("a later append drains")
        .expect("append");

        let system = db.system.lock().await;
        assert!(
            system.get(&hostile, false, None).await.unwrap().is_none(),
            "the lying block is never applied"
        );
        assert!(
            system
                .get(&honest, false, None)
                .await
                .unwrap()
                .is_some_and(|writer| writer.length == 1),
            "the honest block is applied"
        );
        drop(system);
        db.close().await.unwrap();
    }

    /// The reference applies a block whose approval weight is 2^21 (the
    /// promotions digest only fails past 2^24 units); freezing it forked the
    /// Rust peers' views from the JS peers'.
    #[tokio::test]
    async fn a_large_approval_weight_is_applied() {
        let dir = tempfile::tempdir().unwrap();
        let store = Corestore::open_with_primary_key(dir.path(), [39; 32]).unwrap();
        let db = open(&store, TestHandler::new(1_000)).await;
        db.append(vec![Bytes::from_static(b"first")], false)
            .await
            .expect("leave genesis");

        let approvals = vec![crate::encoding::Approval {
            key: [5; 32],
            weight: 1 << 21,
        }];
        let approver = append_raw(
            &db,
            "approver",
            raw_oplog(2_000, None, Some(approvals), b"approve"),
        )
        .await;
        tokio::time::timeout(std::time::Duration::from_secs(60), db.wakeup(approver, 1))
            .await
            .expect("wakeup drains")
            .expect("wakeup");

        let system = db.system.lock().await;
        assert!(
            system.heads.iter().any(|head| head.key == approver),
            "the heads advance to the approving block"
        );
        drop(system);
        db.close().await.unwrap();
    }

    /// `_teardown` closes the cores before it awaits the drain. A drain
    /// parked on a block no peer has (here a landing's system info) must fail
    /// and let `close` return instead of holding it forever.
    #[tokio::test]
    async fn close_returns_while_a_drain_waits_on_a_missing_block() {
        let dir = tempfile::tempdir().unwrap();
        let store = Corestore::open_with_primary_key(dir.path(), [40; 32]).unwrap();
        let db = open(&store, TestHandler::new(1_000)).await;
        db.lock_seeds().fast_forward_to = Some(Landing {
            head: crate::types::Head {
                key: Some([0x77; 32]),
                length: 3,
            },
        });
        let drains = db.stats.drains.load(Ordering::Acquire);
        db.bump_soon();
        for _ in 0..200 {
            if db.stats.drains.load(Ordering::Acquire) > drains {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(
            db.fast_forward_to().is_some(),
            "the drain is parked on the landing"
        );

        let closed = tokio::time::timeout(std::time::Duration::from_secs(10), db.close()).await;
        assert!(closed.is_ok(), "close does not wait on the parked read");
        assert!(
            db.last_error().is_none(),
            "teardown errors are not drain errors"
        );
    }

    /// `_onError` keeps the session open on INTERRUPT whichever task drains;
    /// the driver used to close it.
    #[tokio::test]
    async fn an_interrupt_keeps_the_base_open_on_the_driver_path() {
        let dir = tempfile::tempdir().unwrap();
        let store = Corestore::open_with_primary_key(dir.path(), [41; 32]).unwrap();
        let handler = TestHandler::new(1_000);
        handler.interrupt_once.store(true, Ordering::Release);
        let db = open(&store, Arc::clone(&handler)).await;
        let writable = db.writers.lock().await.writable;
        let mut oplog = raw_oplog(1, None, None, b"stop");
        oplog.optimistic = false;
        db.writers.lock().await.append_local(oplog, writable);
        db.bump_soon();

        let interrupted = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while db.last_error().is_none() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await;
        assert!(interrupted.is_ok(), "the driver ran the interrupted drain");
        // a close the driver scheduled would land within this
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(
            !db.closed.load(Ordering::Acquire),
            "an interrupt is not fatal"
        );
        assert_eq!(db.interrupted().as_deref(), Some("stop"));
        assert!(
            db.last_error()
                .is_some_and(|error| error.contains("Apply interrupted"))
        );
        db.update().await.expect("later drains end at once");
        db.close().await.unwrap();
    }

    /// `_ffSearching` is cleared in a `finally`. A search task that panics
    /// left `ff_searching` set, so no fast-forward ever ran again.
    #[tokio::test]
    async fn a_failed_fast_forward_search_does_not_block_the_next() {
        let dir = tempfile::tempdir().unwrap();
        let store = Corestore::open_with_primary_key(dir.path(), [42; 32]).unwrap();
        let mut handler = TestHandler::new(1_000);
        Arc::get_mut(&mut handler).unwrap().fast_forward = true;
        let db = open(&store, Arc::clone(&handler)).await;

        let mut oplog = raw_oplog(1, None, None, b"head");
        oplog.views = Some(Views {
            flushes: 1,
            system: crate::encoding::ExternalBatch {
                key: [3; 32],
                start: 0,
                length: 1,
            },
            view: None,
        });
        let candidate = append_raw(&db, "candidate", oplog).await;
        *handler.panic_trust.lock().unwrap() = Some(candidate);
        let asked = || {
            handler
                .asked
                .lock()
                .unwrap()
                .iter()
                .filter(|key| **key == candidate)
                .count()
        };
        let hint = Link {
            key: candidate,
            length: 1,
        };
        let search_done = || async {
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                while !db
                    .ff_search
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .as_ref()
                    .is_none_or(JoinHandle::is_finished)
                {
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the search ends");
        };

        db.queue_fast_forward(std::slice::from_ref(&hint));
        search_done().await;
        assert_eq!(asked(), 1, "the first search reached the hook and panicked");
        assert!(
            !db.lock_seeds().ff_searching,
            "the failed search is cleared"
        );

        db.queue_fast_forward(std::slice::from_ref(&hint));
        let second = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while asked() < 2 {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await;
        assert!(second.is_ok(), "a second search runs");
        db.close().await.unwrap();
    }

    struct DryRunTestHandler {
        optimistic: bool,
        applies: Arc<StdMutex<usize>>,
        view_keys: Arc<StdMutex<Vec<Key>>>,
    }

    impl DryRunTestHandler {
        fn new() -> Self {
            Self::with_optimistic(true)
        }

        fn with_optimistic(optimistic: bool) -> Self {
            Self {
                optimistic,
                applies: Arc::new(StdMutex::new(0)),
                view_keys: Arc::new(StdMutex::new(Vec::new())),
            }
        }

        fn applies(&self) -> usize {
            *self.applies.lock().unwrap()
        }

        fn view_keys(&self) -> Vec<Key> {
            self.view_keys.lock().unwrap().clone()
        }
    }

    enum DryOp {
        Put(Bytes, Bytes),
        Del(Bytes),
    }

    impl Handlers for DryRunTestHandler {
        fn optimistic(&self) -> bool {
            self.optimistic
        }

        fn apply<'a, 'b>(
            &'a self,
            nodes: &'a [Node],
            view: &'a Bee,
            host: &'a ApplyCalls<'a, 'b>,
        ) -> BoxFuture<'a, crate::apply_calls::Result<()>> {
            Box::pin(async move {
                self.view_keys.lock().unwrap().push(view.key());
                *self.applies.lock().unwrap() += 1;
                let mut ops = Vec::new();
                let mut empty_flush = false;
                for node in nodes {
                    let Some(raw) = &node.value else {
                        continue;
                    };
                    let text = std::str::from_utf8(raw).unwrap_or("");
                    if text == "reject" {
                        return Err(crate::apply_calls::Error::from(
                            Box::new(std::io::Error::other("rejected op"))
                                as Box<dyn std::error::Error + Send + Sync>,
                        ));
                    }
                    if text == "interrupt" {
                        host.interrupt(Some("dry-run-stop"));
                        return Ok(());
                    }
                    if text == "noop" {
                        continue;
                    }
                    if text == "empty_flush" {
                        empty_flush = true;
                        continue;
                    }
                    if let Some(rest) = text.strip_prefix("put_and_add_writer:") {
                        host.add_writer([0xAB; 32], AddWriterOptions::writer())
                            .await?;
                        if let Some((key, value)) = rest.split_once('=') {
                            ops.push(DryOp::Put(
                                Bytes::copy_from_slice(key.as_bytes()),
                                Bytes::copy_from_slice(value.as_bytes()),
                            ));
                        }
                        continue;
                    }
                    if let Some(rest) = text.strip_prefix("put:") {
                        if let Some((key, value)) = rest.split_once('=') {
                            ops.push(DryOp::Put(
                                Bytes::copy_from_slice(key.as_bytes()),
                                Bytes::copy_from_slice(value.as_bytes()),
                            ));
                        }
                        continue;
                    }
                    if let Some(key) = text.strip_prefix("del:") {
                        ops.push(DryOp::Del(Bytes::copy_from_slice(key.as_bytes())));
                    }
                }
                if !ops.is_empty() || empty_flush {
                    let mut batch = view.batch();
                    for op in ops {
                        match op {
                            DryOp::Put(key, value) => batch.put(key, value),
                            DryOp::Del(key) => batch.del(key),
                        }
                    }
                    batch.flush().await.map_err(|err| {
                        crate::apply_calls::Error::from(
                            Box::new(err) as Box<dyn std::error::Error + Send + Sync>
                        )
                    })?;
                }
                Ok(())
            })
        }

        fn update<'a>(&'a self, _view: &'a Bee, _changes: &'a Changes) -> BoxFuture<'a, ()> {
            Box::pin(async {})
        }

        fn fast_forward(&self) -> Option<crate::apply_view::FastForwardOptions> {
            None
        }
    }

    async fn open_dry_run(store: &Corestore) -> Arc<Autobee> {
        Autobee::open(
            store,
            None,
            Arc::new(DryRunTestHandler::new()) as Arc<dyn Handlers>,
        )
        .await
        .expect("open")
    }

    #[tokio::test]
    async fn dry_run_valid_mutating_op_leaves_view_and_local_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let store = Corestore::open_with_primary_key(dir.path(), [43; 32]).unwrap();
        let db = open_dry_run(&store).await;

        let mutated = db
            .dry_run(vec![Bytes::from_static(b"put:hello=world")], false)
            .await
            .expect("dry_run valid put");
        assert!(mutated, "valid mutating op reports true");
        assert_eq!(db.local.length(), 0, "local oplog remains empty");
        assert_eq!(db.flushes(), 0, "no system flush occurs");
        assert!(
            db.view.bee().get(b"hello").await.unwrap().is_none(),
            "view key remains absent"
        );
        assert!(
            db.working_view.bee().get(b"hello").await.unwrap().is_none(),
            "working_view key remains absent"
        );

        let mutated_with_host = db
            .dry_run(
                vec![Bytes::from_static(b"put_and_add_writer:grant=ok")],
                false,
            )
            .await
            .expect("dry_run host mutation is isolated");
        assert!(mutated_with_host);
        assert_eq!(db.local.length(), 0);
        assert!(db.view.bee().get(b"grant").await.unwrap().is_none());
        assert!(
            db.system
                .lock()
                .await
                .get(&[0xAB; 32], true, None)
                .await
                .unwrap()
                .is_none(),
            "no-op host must not add writers to real system state"
        );

        // Verify isolation against an already populated view as well.
        db.append(vec![Bytes::from_static(b"put:hello=world")], false)
            .await
            .expect("real append");
        assert_eq!(db.local.length(), 1);
        assert_eq!(
            db.view
                .bee()
                .get(b"hello")
                .await
                .unwrap()
                .expect("committed key")
                .value,
            Bytes::from_static(b"world")
        );

        let mutated_overwrite = db
            .dry_run(vec![Bytes::from_static(b"put:hello=changed")], false)
            .await
            .expect("dry_run overwrite");
        assert!(mutated_overwrite);
        assert_eq!(db.local.length(), 1, "local length stays unchanged");
        assert_eq!(
            db.view
                .bee()
                .get(b"hello")
                .await
                .unwrap()
                .expect("original value preserved")
                .value,
            Bytes::from_static(b"world")
        );
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn dry_run_noop_op_returns_false() {
        let dir = tempfile::tempdir().unwrap();
        let store = Corestore::open_with_primary_key(dir.path(), [44; 32]).unwrap();
        let db = open_dry_run(&store).await;

        assert!(
            !db.dry_run(Vec::new(), false)
                .await
                .expect("empty batch is a no-op")
        );
        assert!(
            !db.dry_run(vec![Bytes::from_static(b"noop")], false)
                .await
                .expect("skipped op is a no-op")
        );
        assert!(
            !db.dry_run(vec![Bytes::from_static(b"empty_flush")], false)
                .await
                .expect("empty flush on empty tree is a no-op")
        );
        assert!(
            !db.dry_run(vec![Bytes::from_static(b"del:missing")], false)
                .await
                .expect("deleting missing key on empty tree is a no-op")
        );
        assert_eq!(db.local.length(), 0);
        assert_eq!(db.flushes(), 0);

        db.append(vec![Bytes::from_static(b"put:k=same")], false)
            .await
            .expect("seed view");
        assert!(
            !db.dry_run(vec![Bytes::from_static(b"put:k=same")], false)
                .await
                .expect("writing identical value is a no-op")
        );
        assert!(
            !db.dry_run(vec![Bytes::from_static(b"del:missing")], false)
                .await
                .expect("deleting missing key on populated tree is a no-op")
        );
        assert_eq!(db.local.length(), 1);
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn dry_run_invalid_op_returns_err_without_mutating_or_closing() {
        let dir = tempfile::tempdir().unwrap();
        let store = Corestore::open_with_primary_key(dir.path(), [45; 32]).unwrap();
        let db = open_dry_run(&store).await;

        let err = db
            .dry_run(vec![Bytes::from_static(b"reject")], false)
            .await
            .expect_err("rejected op returns Err");
        assert!(err.to_string().contains("rejected op"));
        assert_eq!(db.local.length(), 0);
        assert_eq!(db.flushes(), 0);
        assert!(!db.closed.load(Ordering::Acquire));
        assert!(db.last_error().is_none());
        assert!(!db.is_interrupting());

        let interrupt_err = db
            .dry_run(vec![Bytes::from_static(b"interrupt")], false)
            .await
            .expect_err("interrupted dry_run returns Err");
        assert!(interrupt_err.to_string().contains("Apply interrupted"));
        assert!(!db.is_interrupting(), "dry_run interrupt stays isolated");
        assert!(db.interrupted().is_none());
        assert!(!db.closed.load(Ordering::Acquire));
        assert_eq!(db.local.length(), 0);

        // Session remains healthy and accepts real appends afterward.
        db.append(vec![Bytes::from_static(b"put:after=ok")], false)
            .await
            .expect("append succeeds after dry_run error");
        assert_eq!(db.local.length(), 1);
        assert_eq!(
            db.view
                .bee()
                .get(b"after")
                .await
                .unwrap()
                .expect("key applied")
                .value,
            Bytes::from_static(b"ok")
        );
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn dry_run_empty_view_uses_real_view_key() {
        let dir = tempfile::tempdir().unwrap();
        let store = Corestore::open_with_primary_key(dir.path(), [46; 32]).unwrap();
        let handler = Arc::new(DryRunTestHandler::new());
        let db = Autobee::open(&store, None, Arc::clone(&handler) as Arc<dyn Handlers>)
            .await
            .expect("open");
        assert_eq!(db.view.bee().head().map(|head| head.length), Some(0));
        assert!(
            db.dry_run(vec![Bytes::from_static(b"put:key=value")], false)
                .await
                .expect("dry_run on empty view")
        );
        assert_eq!(handler.view_keys(), vec![db.view.bee().key()]);
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn dry_run_mirrors_writer_gates() {
        let dir = tempfile::tempdir().unwrap();
        let store = Corestore::open_with_primary_key(dir.path(), [47; 32]).unwrap();
        let handler = Arc::new(DryRunTestHandler::with_optimistic(false));
        let db = Autobee::open(&store, None, Arc::clone(&handler) as Arc<dyn Handlers>)
            .await
            .expect("open");
        {
            let mut writers = db.writers.lock().await;
            writers.writable = false;
        }
        let err = db
            .dry_run(vec![Bytes::from_static(b"put:a=b")], false)
            .await
            .expect_err("non-writable, non-optimistic dry_run fails");
        assert!(err.to_string().contains("Not writable"));

        {
            let mut writers = db.writers.lock().await;
            if let Some(writer) = writers.get_mut(&db.local_key) {
                writer.is_added = false;
            }
        }
        assert!(
            !db.dry_run(vec![Bytes::from_static(b"put:a=b")], true)
                .await
                .expect("optimistic dry_run on a skipped writer")
        );
        assert_eq!(handler.applies(), 0, "skipped batch never calls apply");
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn cooperative_budget_resets_after_multi_step_and_time_budget() {
        let mut budget = CooperativeBudget::new();
        budget.checkpoint().await;
        budget.checkpoint().await;
        assert_eq!(budget.steps, 0, "yields and resets after multiple steps");

        if let Some(expired) = std::time::Instant::now().checked_sub(DRAIN_YIELD_BUDGET) {
            budget.slice_start = expired;
            budget.checkpoint().await;
            assert_eq!(
                budget.steps, 0,
                "yields immediately once slice exceeds budget"
            );
        }
    }
}
