// SPDX-FileCopyrightText: 2026 European Centre for Medium-Range Weather Forecasts (ECMWF)
//
// SPDX-License-Identifier: Apache-2.0

pub mod executor;
pub mod queue;

pub use executor::{AsyncPoolExecutor, RemotePoolConfig, RemotePoolExecutor, ThreadPoolExecutor};
pub use queue::{
    AgePriorityQueue, CostWeightedQueue, FifoQueue, LaneQueue, LanesConfig, Queue, QueueKind,
    WorkerClass,
};

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;

use dashmap::DashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

use crate::actions::{ActionError, TargetResult};
use crate::job::Job;
use crate::metrics;
use crate::worker_server::WorkerServer;

pub const DEFAULT_QUEUE_CAPACITY: usize = 500_000;

/// Selects the executor implementation to construct from config.
///
/// Concurrency is specified per-executor because it only applies to local
/// pool executors (`async_pool`, `thread_pool`).  `remote_pool` delegates to
/// external workers and has no local concurrency knob.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ExecutorKind {
    AsyncPool {
        #[serde(default)]
        concurrency: Option<usize>,
    },
    ThreadPool {
        #[serde(default)]
        concurrency: Option<usize>,
    },
    RemotePool {
        #[serde(flatten)]
        config: RemotePoolConfig,
    },
}

/// A pending item is a work future paired with a reply channel.
///
/// The queue only stores `Job` metadata for ordering. The actual async work
/// and the channel to send its result back live here, keyed by `job.id`.
///
/// The optional semaphore permit is held while the job waits in the queue.
/// When the executor removes this entry, the permit drops and frees the slot.
pub type PendingItem<T> = (
    DispatchGuard,
    BoxFuture<'static, Result<T, ActionError>>,
    oneshot::Sender<Result<T, ActionError>>,
    Option<OwnedSemaphorePermit>,
    Instant, // enqueued_at — for queue wait-time metric
);

/// Maps `job.id` to the pending work and reply channel.
pub type PendingMap<T> = Mutex<HashMap<String, PendingItem<T>>>;

/// An executor controls how queued work is scheduled and run.
///
/// Each executor owns its scheduling loop. The dispatcher calls
/// `start_scheduler` once at construction, passing the queue and pending map.
/// The executor is then responsible for pulling jobs from the queue, resolving
/// the corresponding work future from the pending map, and running it.
pub trait Executor<T: Send + 'static>: Send + Sync {
    fn start_scheduler(
        &self,
        queue: Arc<dyn Queue>,
        pending: Arc<PendingMap<T>>,
    ) -> Result<(), String>;
}

// ================================
//   Per-user admission limit
// ================================

/// Config for a hard per-user cap on jobs admitted to a dispatcher.
///
/// Counts jobs that are queued OR in-flight for this dispatcher (from
/// `dispatch` until the work future resolves or is dropped). When a user is
/// already at `max`, further dispatches for that user are rejected with
/// [`ActionError::UserLimitExceeded`] rather than queued. (More sophisticated
/// per-user fair scheduling / de-weighting is a separate future change to the
/// queue itself; this is a simple hard admission cap.)
///
/// The user identity is always `(realm, username)`, read from `job.user.auth`.
/// A job whose user lacks either is unidentifiable and is NOT limited
/// (fail-open), so an anonymous/unauthenticated request is never wrongly
/// rejected.
///
/// The effective ceiling is **identity-derived**: the value is the maximum over
/// the applicable candidates — the global `default` (YAML `max`), the user's
/// realm `default`, and the ceiling for each of the user's realm-scoped roles
/// ([`RealmLimit::roles`]). Roles are scoped to their realm: a role only
/// matches within the user's own realm block.
///
/// The YAML key `max` maps to the `default` field at each level.
#[derive(Debug, Clone, Default)]
pub struct UserLimitConfig {
    /// Global default ceiling, applied when the user's realm has no block (YAML
    /// key `max`). `None` means no global ceiling; `0` denies all jobs for a
    /// matched user (useful as a deny-by-default floor that roles can raise).
    pub default: Option<usize>,
    /// Per-realm ceiling blocks, keyed by realm name.
    pub realms: HashMap<String, RealmLimit>,
}

/// A per-realm ceiling block: an optional realm-level default and per-role
/// ceilings scoped to this realm.
#[derive(Debug, Clone, Default)]
pub struct RealmLimit {
    /// Realm-level default ceiling (YAML key `max`), applied to users in this
    /// realm that have no matching role. `None` means no realm default; `0`
    /// denies all jobs unless a matching role raises the ceiling.
    pub default: Option<usize>,
    /// Ceiling by role name, scoped to this realm.
    pub roles: HashMap<String, usize>,
}

/// How long a lazy-mode broker trusts a cached per-dispatcher count before refreshing.
const LAZY_RECONCILE_INTERVAL: Duration = Duration::from_secs(2);
/// Limits at or below this use strict cross-broker enforcement; above it, lazy.
const STRICT_MAX_THRESHOLD: usize = 3;
/// Upper bound on a single `list_user_slots` call in the admission path.
/// Prevents a slow or stuck backend from wedging the dispatcher queue
/// indefinitely — on timeout the admission decision fails open (admits
/// the job) rather than blocking other users.
const LIST_SLOTS_TIMEOUT: Duration = Duration::from_secs(5);

/// Tracks per-user queued-or-in-flight counts for a single dispatcher.
///
/// The cap is always PER-DISPATCHER (per route target) and per-user — never a
/// global tally across dispatchers. With no store it is broker-local only. With
/// a store it synchronises that per-dispatcher count across the dispatcher's
/// broker replicas: **strict** (`max <= 3`) consults the store on every admit
/// and enforces the cap by cross-replica FIFO rank; **lazy** (`max > 3`) gates
/// on the local count and reconciles a cached per-dispatcher count periodically,
/// tolerating brief over-use.
pub(crate) struct UserLimiter {
    cfg: UserLimitConfig,
    scope: String,
    broker_id: String,
    counts: DashMap<String, usize>,
    store: Option<Arc<dyn crate::db::PersistenceStore>>,
    /// Lazy mode: user -> (last synced per-dispatcher count, when refreshed).
    cached_count: DashMap<String, (usize, Instant)>,
}

impl UserLimiter {
    fn new(
        cfg: UserLimitConfig,
        scope: String,
        broker_id: String,
        store: Option<Arc<dyn crate::db::PersistenceStore>>,
    ) -> Self {
        Self {
            cfg,
            scope,
            broker_id,
            counts: DashMap::new(),
            store,
            cached_count: DashMap::new(),
        }
    }

    /// Whether the resolved `max` uses strict cross-broker enforcement. Derived
    /// per-user from the resolved ceiling (not a per-dispatcher property).
    ///
    /// Note: because the ceiling is identity-derived and roles are NOT part of
    /// the store key `(scope, realm, username)`, if a user's roles change the
    /// resolved ceiling across this threshold, the same `user_key` may be
    /// enforced strictly for one job and lazily for another. This is tolerated:
    /// both modes bias toward availability (fail-open) and the mismatch only
    /// relaxes strictness briefly; it never over-counts a user's true identity.
    fn strict(max: usize) -> bool {
        max <= STRICT_MAX_THRESHOLD
    }

    /// Resolve the per-user identity `realm\u{1f}username` and the effective
    /// ceiling for `user`, or `None` when the user is unidentifiable
    /// (missing/non-string `realm` or `username`) or when no ceiling applies
    /// (fail-open — not limited).
    ///
    /// The effective ceiling is the maximum over the applicable candidates: the
    /// global default, the user's realm default, and the ceiling for each of
    /// the user's realm-scoped roles. Role lookup is confined to the user's own
    /// realm block; roles under any other realm are never considered. Malformed
    /// or missing roles are treated as no-match and never panic.
    fn resolve(&self, user: &serde_json::Value) -> Option<(String, usize)> {
        let realm = user.pointer("/auth/realm").and_then(|v| v.as_str())?;
        let username = user.pointer("/auth/username").and_then(|v| v.as_str())?;
        let key = format!("{realm}\u{1f}{username}");

        let mut effective: Option<usize> = self.cfg.default;
        if let Some(realm_block) = self.cfg.realms.get(realm) {
            if let Some(realm_default) = realm_block.default {
                effective = Some(effective.map_or(realm_default, |e| e.max(realm_default)));
            }
            if let Some(roles) = user.pointer("/auth/roles").and_then(|v| v.as_array()) {
                for role in roles.iter().filter_map(|r| r.as_str()) {
                    if let Some(&role_max) = realm_block.roles.get(role) {
                        effective = Some(effective.map_or(role_max, |e| e.max(role_max)));
                    }
                }
            }
        }

        effective.map(|max| (key, max))
    }

    /// Atomically admit one job locally if under the cap. Ok(new count) or
    /// Err(current at-cap count).
    fn try_admit_local(&self, key: &str, max: usize) -> Result<usize, usize> {
        let mut slot = self.counts.entry(key.to_string()).or_insert(0);
        if *slot >= max {
            Err(*slot)
        } else {
            *slot += 1;
            Ok(*slot)
        }
    }

    /// Increment the local count without checking the cap (used when a store is
    /// the authority for admission but we still track a local estimate).
    fn incr_local(&self, key: &str) {
        *self.counts.entry(key.to_string()).or_insert(0) += 1;
    }

    /// Release one local slot for `key`, dropping the entry at zero.
    fn release_local(&self, key: &str) {
        if let Some(mut slot) = self.counts.get_mut(key) {
            *slot = slot.saturating_sub(1);
        }
        self.counts.remove_if(key, |_, v| *v == 0);
    }

    fn guard(self: &Arc<Self>, key: &str, job_id: &str) -> UserLimitGuard {
        UserLimitGuard {
            limiter: Arc::clone(self),
            key: key.to_string(),
            job_id: job_id.to_string(),
        }
    }

    /// Admit one job for `user_key`, returning a guard on success or `None` when
    /// over the cap. Store errors fail OPEN (admit) — availability over strictness.
    async fn admit(
        self: &Arc<Self>,
        user_key: &str,
        job_id: &str,
        max: usize,
    ) -> Option<UserLimitGuard> {
        // A resolved ceiling of 0 denies every job for this user (e.g. a target
        // whose default is 0 but which grants a positive ceiling only to certain
        // roles). Reject immediately without touching the store.
        if max == 0 {
            return None;
        }
        let Some(store) = self.store.clone() else {
            // Broker-local only.
            return self
                .try_admit_local(user_key, max)
                .ok()
                .map(|_| self.guard(user_key, job_id));
        };

        if Self::strict(max) {
            // Strict: the store is authoritative via a cross-replica FIFO rank.
            let reserved = match store
                .reserve_user_slot(&self.scope, user_key, job_id, &self.broker_id)
                .await
            {
                Ok(seq) => Some(seq),
                Err(err) => {
                    tracing::warn!(error = %err, scope = %self.scope, "user-limit reserve failed; failing open");
                    None
                }
            };
            // From here the guard owns both the local count and the store entry,
            // so every exit path (rejection or a dropped future) releases them.
            self.incr_local(user_key);
            let guard = self.guard(user_key, job_id);
            let Some(seq) = reserved else {
                return Some(guard); // fail open: reserve failed
            };
            let entries = match tokio::time::timeout(
                LIST_SLOTS_TIMEOUT,
                store.list_user_slots(&self.scope, user_key),
            )
            .await
            {
                Ok(Ok(entries)) => entries,
                Ok(Err(err)) => {
                    tracing::warn!(error = %err, scope = %self.scope, "user-limit list failed; failing open");
                    return Some(guard);
                }
                Err(_) => {
                    tracing::warn!(
                        scope = %self.scope,
                        timeout = ?LIST_SLOTS_TIMEOUT,
                        "user-limit list timed out; failing open",
                    );
                    return Some(guard);
                }
            };
            // Rank our entry among this dispatcher's in-flight entries for the
            // user by (seq, job_id): the first `max` survive, the rest back out.
            // Deterministic across the dispatcher's replicas, so exactly `max`
            // are admitted for this (dispatcher, user) — not a global tally.
            let mut ordered: Vec<(u64, &str)> =
                entries.iter().map(|e| (e.seq, e.job_id.as_str())).collect();
            ordered.sort_unstable();
            let rank = ordered
                .iter()
                .position(|(s, jid)| *s == seq && *jid == job_id)
                .unwrap_or(0);
            if rank < max {
                Some(guard)
            } else {
                drop(guard); // releases the local count and the store entry
                None
            }
        } else {
            // Lazy: local gate first (local <= synced count, so a full local
            // count means definitely full), then a periodically-refreshed
            // per-dispatcher view from the store.
            if self.try_admit_local(user_key, max).is_err() {
                return None;
            }
            // Guard owns the local increment + store release from here on.
            let guard = self.guard(user_key, job_id);
            if let Err(err) = store
                .reserve_user_slot(&self.scope, user_key, job_id, &self.broker_id)
                .await
            {
                tracing::warn!(error = %err, scope = %self.scope, "user-limit reserve failed; failing open");
                return Some(guard);
            }
            let fresh = self
                .cached_count
                .get(user_key)
                .map(|v| v.1.elapsed() < LAZY_RECONCILE_INTERVAL);
            let synced = if fresh == Some(true) {
                self.cached_count.get(user_key).map(|v| v.0).unwrap_or(0)
            } else {
                match tokio::time::timeout(
                    LIST_SLOTS_TIMEOUT,
                    store.list_user_slots(&self.scope, user_key),
                )
                .await
                {
                    Ok(Ok(entries)) => {
                        self.cached_count
                            .insert(user_key.to_string(), (entries.len(), Instant::now()));
                        entries.len()
                    }
                    Ok(Err(err)) => {
                        tracing::warn!(error = %err, scope = %self.scope, "user-limit list failed; failing open");
                        return Some(guard);
                    }
                    Err(_) => {
                        tracing::warn!(
                            scope = %self.scope,
                            timeout = ?LIST_SLOTS_TIMEOUT,
                            "user-limit list timed out; failing open",
                        );
                        return Some(guard);
                    }
                }
            };
            if synced > max {
                drop(guard); // releases the local count and the store entry
                None
            } else {
                Some(guard)
            }
        }
    }
}

/// RAII guard that releases a user's admission slot when the work future
/// resolves or is dropped (completion, error, cancellation, or dispatcher drain).
///
/// The local slot is released synchronously; the shared-store entry is released
/// on a spawned task (fire-and-forget). The reclaim sweeper is the backstop if
/// that release is lost (e.g. broker crash).
pub(crate) struct UserLimitGuard {
    limiter: Arc<UserLimiter>,
    key: String,
    job_id: String,
}

impl Drop for UserLimitGuard {
    fn drop(&mut self) {
        self.limiter.release_local(&self.key);
        if let Some(store) = &self.limiter.store {
            let Ok(handle) = tokio::runtime::Handle::try_current() else {
                tracing::warn!(
                    scope = %self.limiter.scope,
                    key = %self.key,
                    "UserLimitGuard dropped outside a tokio runtime; \
                     skipping store release (reclaim sweeper is the backstop)",
                );
                return;
            };
            let store = Arc::clone(store);
            let scope = self.limiter.scope.clone();
            let key = self.key.clone();
            let job_id = self.job_id.clone();
            handle.spawn(async move {
                if let Err(err) = store.release_user_slot(&scope, &key, &job_id).await {
                    tracing::warn!(error = %err, scope = %scope, "user-limit release failed (reclaim sweeper is the backstop)");
                }
            });
        }
    }
}

// ================================
//   Dispatcher
// ================================

/// Composes a [`Queue`] with an [`Executor`].
///
/// The queue controls *ordering* — which job runs next. The executor
/// controls *scheduling and execution* — it owns the loop that pulls jobs
/// from the queue and decides how to run the associated work.
///
/// When `dispatch` is called the job is enqueued for ordering and the caller
/// suspends. The executor's scheduler is the entity that dequeues jobs,
/// resolves pending work, and sends results back to suspended callers.
pub struct Dispatcher<T: Send + 'static> {
    queue: Arc<dyn Queue>,
    pending: Arc<PendingMap<T>>,
    admission: Arc<Semaphore>,
    closing: Arc<AtomicBool>,
    /// Optional hard per-user admission cap (queued + in-flight).
    user_limiter: Option<Arc<UserLimiter>>,
}

impl<T: Send + 'static> Clone for Dispatcher<T> {
    fn clone(&self) -> Self {
        Self {
            queue: Arc::clone(&self.queue),
            pending: Arc::clone(&self.pending),
            admission: Arc::clone(&self.admission),
            closing: Arc::clone(&self.closing),
            user_limiter: self.user_limiter.clone(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DispatchGuard {
    None,
    Cancelled,
    CancelledOrClientGone,
}

impl<T: Send + 'static> Dispatcher<T> {
    /// Shut this dispatcher down: close the queue (causing executor tasks to
    /// exit), close the admission semaphore (rejecting new dispatches), and
    /// fail any callers still waiting for a queued result.
    pub fn close(&self) {
        self.closing.store(true, Ordering::Release);
        self.admission.close();
        self.queue.close();
        let stranded: Vec<oneshot::Sender<Result<T, ActionError>>> = self
            .pending
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .drain()
            .map(|(_, (_guard, _work, reply_tx, _permit, _enqueued_at))| reply_tx)
            .collect();
        metrics::record_queue_drained(stranded.len());
        for reply_tx in stranded {
            let _ = reply_tx.send(Err(ActionError::ResourceError(
                "dispatcher closed".to_string(),
            )));
        }
    }

    /// Build a `Dispatcher` from config values, returning `Ok(None)` if neither
    /// queue nor executor is specified (no scheduling needed).
    ///
    /// Returns `Err` when the configuration is internally inconsistent (e.g.
    /// `remote_pool` executor without a `remote` target or missing worker server).
    pub fn from_config(
        queue: Option<&QueueKind>,
        executor: Option<&ExecutorKind>,
        pool_name: Option<&str>,
        worker_server: Option<Arc<WorkerServer>>,
        queue_capacity: usize,
    ) -> Result<Option<Self>, String> {
        if queue.is_none() && executor.is_none() {
            return Ok(None);
        }
        const DEFAULT_POOL_SIZE: usize = 256;
        if let Some(QueueKind::Lanes(cfg)) = queue {
            cfg.validate()?;
        }
        let reserved_pools: Vec<String> = match queue {
            Some(QueueKind::Lanes(cfg)) => cfg.reserved_pools.clone(),
            _ => Vec::new(),
        };
        if !reserved_pools.is_empty() && !matches!(executor, Some(ExecutorKind::RemotePool { .. }))
        {
            return Err("queue.reserved_pools is only valid on `type: remote` targets".to_string());
        }
        let executor: Arc<dyn Executor<T>> = match executor {
            None => {
                tracing::debug!(
                    "no executor specified, defaulting to async_pool({})",
                    DEFAULT_POOL_SIZE
                );
                Arc::new(AsyncPoolExecutor::new(DEFAULT_POOL_SIZE))
            }
            Some(ExecutorKind::AsyncPool { concurrency: None }) => {
                Arc::new(AsyncPoolExecutor::new(DEFAULT_POOL_SIZE))
            }
            Some(ExecutorKind::AsyncPool {
                concurrency: Some(n),
            }) => Arc::new(AsyncPoolExecutor::new(*n)),
            Some(ExecutorKind::ThreadPool { concurrency }) => Arc::new(ThreadPoolExecutor::new(
                concurrency.unwrap_or(DEFAULT_POOL_SIZE),
            )),
            Some(ExecutorKind::RemotePool { config: cfg }) => {
                if TypeId::of::<T>() != TypeId::of::<TargetResult>() {
                    return Err(
                        "remote_pool executor can only be used with target actions".to_string()
                    );
                }
                let pool_name = pool_name.ok_or_else(|| {
                    "remote_pool executor requires a named target registry entry (pool name)"
                        .to_string()
                })?;
                let worker_server = worker_server.ok_or_else(|| {
                    "remote_pool executor requires bits.worker_server to be configured".to_string()
                })?;
                let heartbeat_timeout = Duration::try_from_secs_f64(cfg.heartbeat_timeout_secs)
                    .map_err(|e| format!("remote_pool: invalid heartbeat_timeout_secs: {e}"))?;
                if heartbeat_timeout.is_zero() {
                    return Err("remote_pool: heartbeat_timeout_secs must be positive".to_string());
                }
                let callback_url = worker_server.callback_url(pool_name);
                let concrete: Arc<dyn Executor<TargetResult>> = Arc::new(
                    RemotePoolExecutor::new(pool_name, heartbeat_timeout, worker_server)
                        .with_callback_url(callback_url)
                        .with_reserved_pools(reserved_pools),
                );
                let any: Box<dyn Any> = Box::new(concrete);
                *any.downcast::<Arc<dyn Executor<T>>>().map_err(|_| {
                    "remote_pool: internal type mismatch (T != TargetResult)".to_string()
                })?
            }
        };
        if queue.is_none() {
            tracing::debug!("no queue specified, defaulting to fifo");
        }
        let queue: Arc<dyn Queue> = match queue.unwrap_or(&QueueKind::Fifo) {
            QueueKind::Fifo => Arc::new(FifoQueue::new()),
            QueueKind::CostWeighted => Arc::new(CostWeightedQueue::new()),
            QueueKind::AgePriority => Arc::new(AgePriorityQueue::new()),
            QueueKind::Lanes(cfg) => Arc::new(LaneQueue::new(cfg.clone())),
        };
        Ok(Some(Self::new(queue, executor, queue_capacity)?))
    }

    pub fn new(
        queue: Arc<dyn Queue>,
        executor: Arc<dyn Executor<T>>,
        queue_capacity: usize,
    ) -> Result<Self, String> {
        if queue_capacity == 0 {
            return Err("queue_capacity must be greater than zero".to_string());
        }
        let pending: Arc<PendingMap<T>> = Arc::new(Mutex::new(HashMap::new()));
        let admission = Arc::new(Semaphore::new(queue_capacity));

        executor.start_scheduler(Arc::clone(&queue), Arc::clone(&pending))?;

        Ok(Self {
            queue,
            pending,
            admission,
            closing: Arc::new(AtomicBool::new(false)),
            user_limiter: None,
        })
    }

    /// Attach (or clear) a per-user admission cap. `scope` is the shared key for
    /// cross-broker accounting (targets cached by name share a scope, hence a
    /// limit); `broker_id` tags this broker's entries; `store`, when present,
    /// enables cross-broker strict/lazy sync. See [`UserLimitConfig`].
    pub fn with_user_limit(
        mut self,
        cfg: Option<UserLimitConfig>,
        scope: &str,
        broker_id: &str,
        store: Option<Arc<dyn crate::db::PersistenceStore>>,
    ) -> Self {
        self.user_limiter = cfg.map(|c| {
            Arc::new(UserLimiter::new(
                c,
                scope.to_string(),
                broker_id.to_string(),
                store,
            ))
        });
        self
    }

    pub fn dispatch(
        &self,
        job: &Job,
        guard: DispatchGuard,
        work: BoxFuture<'static, Result<T, ActionError>>,
    ) -> BoxFuture<'static, Result<T, ActionError>> {
        let (reply_tx, reply_rx) = oneshot::channel();
        let pending = Arc::clone(&self.pending);
        let queue = Arc::clone(&self.queue);
        let admission = Arc::clone(&self.admission);
        let closing = Arc::clone(&self.closing);
        let user_limiter = self.user_limiter.clone();
        let resolved = user_limiter.as_ref().and_then(|l| l.resolve(&job.user));
        let job_to_enqueue = job.clone();
        let cancelled = job.cancelled.clone();
        let pollers = job.active_pollers.clone();
        let deadline_nanos = job.reconnect_deadline_nanos.clone();
        let queued_cancelled = job.cancelled.clone();
        let queued_pollers = job.active_pollers.clone();
        let queued_deadline_nanos = job.reconnect_deadline_nanos.clone();
        let change_notify = job.dispatch_notify.clone();
        Box::pin(async move {
            // Hard per-user admission cap: reject when the user already has
            // `max` jobs queued or in-flight (broker-local, and cross-broker via
            // the store when configured). The guard is moved into the work
            // future below so the slot is held for the whole queued+in-flight
            // span and released on any exit path.
            let user_guard = match (&user_limiter, &resolved) {
                (Some(limiter), Some((key, max))) => {
                    match limiter.admit(key, &job_to_enqueue.id, *max).await {
                        Some(guard) => Some(guard),
                        None => {
                            return Err(ActionError::UserLimitExceeded(format!(
                                "user is at the per-user limit ({max}) for this route"
                            )));
                        }
                    }
                }
                _ => None,
            };

            let permit = match admission.try_acquire_owned() {
                Ok(p) => p,
                Err(tokio::sync::TryAcquireError::NoPermits) => {
                    return Err(ActionError::QueueFull(
                        "dispatcher queue is full".to_string(),
                    ));
                }
                Err(tokio::sync::TryAcquireError::Closed) => {
                    return Err(ActionError::ResourceError("dispatcher closed".to_string()));
                }
            };

            if closing.load(Ordering::Acquire) {
                return Err(ActionError::ResourceError("dispatcher closed".to_string()));
            }

            let guarded_work: BoxFuture<'static, Result<T, ActionError>> = Box::pin(async move {
                // Held for the queued + in-flight span; releases the per-user
                // slot when work completes, errors, is cancelled, or is dropped.
                let _user_guard = user_guard;
                match guard {
                    DispatchGuard::None => {}
                    DispatchGuard::Cancelled => {
                        if cancelled.load(Ordering::Acquire) {
                            return Err(ActionError::Cancelled);
                        }
                    }
                    DispatchGuard::CancelledOrClientGone => {
                        if cancelled.load(Ordering::Acquire) {
                            return Err(ActionError::Cancelled);
                        }
                        if !crate::job::is_client_present(&pollers, &deadline_nanos) {
                            return Err(ActionError::ClientGone);
                        }
                    }
                }

                work.await
            });

            let job_id = job_to_enqueue.id.clone();
            {
                let mut map = pending.lock().unwrap_or_else(|p| p.into_inner());
                if closing.load(Ordering::Acquire) {
                    return Err(ActionError::ResourceError("dispatcher closed".to_string()));
                }
                map.insert(
                    job_id.clone(),
                    (guard, guarded_work, reply_tx, Some(permit), Instant::now()),
                );
            }
            metrics::record_queue_enqueued();
            queue.enqueue(job_to_enqueue);

            let mut reply_rx = reply_rx;
            loop {
                // Arm before checking state so cancellation or a poller change cannot
                // be missed between the predicate and the wait below.
                let changed = change_notify.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();

                let queued_error = match guard {
                    DispatchGuard::None => None,
                    DispatchGuard::Cancelled => queued_cancelled
                        .load(Ordering::Acquire)
                        .then_some(ActionError::Cancelled),
                    DispatchGuard::CancelledOrClientGone => {
                        if queued_cancelled.load(Ordering::Acquire) {
                            Some(ActionError::Cancelled)
                        } else if !crate::job::is_client_present(
                            &queued_pollers,
                            &queued_deadline_nanos,
                        ) {
                            Some(ActionError::ClientGone)
                        } else {
                            None
                        }
                    }
                };

                if let Some(error) = queued_error {
                    // The pending-map removal winner owns queued cleanup. If an
                    // executor already removed this entry, worker ownership has begun
                    // and existing in-flight behaviour must remain unchanged.
                    let removal = {
                        let mut map = pending.lock().unwrap_or_else(|p| p.into_inner());
                        let still_abandoned = match error {
                            ActionError::Cancelled => queued_cancelled.load(Ordering::Acquire),
                            ActionError::ClientGone => !crate::job::is_client_present(
                                &queued_pollers,
                                &queued_deadline_nanos,
                            ),
                            _ => false,
                        };
                        still_abandoned.then(|| map.remove(&job_id))
                    };

                    match removal {
                        Some(Some(item)) => {
                            // This branch wins the removal race against the executor's own
                            // dequeue loop: the job was abandoned (client gone / cancelled)
                            // while still queued, so it is never handed to an executor and
                            // none of the `record_queue_dequeued` call sites in
                            // executor/{async_pool,thread_pool,remote_pool}.rs will run for
                            // it. Account for the dequeue here so `queue_depth` doesn't leak
                            // by one for every job abandoned before dispatch.
                            let (.., enqueued_at) = &item;
                            metrics::record_queue_dequeued(*enqueued_at);

                            // Dropping the tombstoned pending item releases both the
                            // queue-capacity permit and the local/store user-limit guard.
                            drop(item);
                            return Err(error);
                        }
                        Some(None) => {
                            return reply_rx.await.map_err(|_| {
                                ActionError::ResourceError("dispatcher closed".into())
                            })?;
                        }
                        None => continue, // a poller reconnected at the deadline
                    }
                }

                if guard == DispatchGuard::CancelledOrClientGone
                    && queued_pollers.load(Ordering::Acquire) == 0
                {
                    let reconnect_deadline = tokio::time::Instant::from_std(
                        crate::job::nanos_to_instant(queued_deadline_nanos.load(Ordering::Acquire)),
                    );
                    tokio::select! {
                        result = &mut reply_rx => {
                            return result.map_err(|_| ActionError::ResourceError("dispatcher closed".into()))?;
                        }
                        _ = &mut changed => {}
                        _ = tokio::time::sleep_until(reconnect_deadline) => {}
                    }
                } else {
                    tokio::select! {
                        result = &mut reply_rx => {
                            return result.map_err(|_| ActionError::ResourceError("dispatcher closed".into()))?;
                        }
                        _ = &mut changed => {}
                    }
                }
            }
        })
    }
}

#[cfg(test)]
mod user_limit_resolution_tests {
    use super::*;
    use serde_json::json;

    fn limiter(cfg: UserLimitConfig) -> UserLimiter {
        UserLimiter::new(cfg, "scope".to_string(), "broker-0".to_string(), None)
    }

    fn realm(default: Option<usize>, roles: &[(&str, usize)]) -> RealmLimit {
        RealmLimit {
            default,
            roles: roles.iter().map(|(k, v)| (k.to_string(), *v)).collect(),
        }
    }

    fn user(realm: &str, username: &str, roles: &[&str]) -> serde_json::Value {
        json!({ "auth": { "realm": realm, "username": username, "roles": roles } })
    }

    #[test]
    fn default_only_matches_todays_behaviour() {
        let l = limiter(UserLimitConfig {
            default: Some(4),
            realms: HashMap::new(),
        });
        assert_eq!(
            l.resolve(&user("ecmwf", "alice", &[])),
            Some(("ecmwf\u{1f}alice".to_string(), 4))
        );
    }

    #[test]
    fn realm_default_beats_global_default() {
        let mut realms = HashMap::new();
        realms.insert("ecmwf".to_string(), realm(Some(20), &[]));
        let l = limiter(UserLimitConfig {
            default: Some(4),
            realms,
        });
        // max(global 4, realm 20) = 20.
        assert_eq!(l.resolve(&user("ecmwf", "alice", &[])).unwrap().1, 20);
        // A realm with no block falls back to the global default.
        assert_eq!(l.resolve(&user("other", "bob", &[])).unwrap().1, 4);
    }

    #[test]
    fn role_beats_realm_default_and_multiple_roles_take_max() {
        let mut realms = HashMap::new();
        realms.insert(
            "ecmwf".to_string(),
            realm(Some(20), &[("premium", 100), ("admin", 1000)]),
        );
        let l = limiter(UserLimitConfig {
            default: Some(4),
            realms,
        });
        // Single matching role: max(4, 20, 100) = 100.
        assert_eq!(
            l.resolve(&user("ecmwf", "alice", &["premium"])).unwrap().1,
            100
        );
        // Multiple matching roles: max(4, 20, 100, 1000) = 1000.
        assert_eq!(
            l.resolve(&user("ecmwf", "alice", &["premium", "admin"]))
                .unwrap()
                .1,
            1000
        );
    }

    #[test]
    fn roles_are_scoped_to_their_realm() {
        let mut realms = HashMap::new();
        realms.insert("realm-a".to_string(), realm(None, &[("premium", 100)]));
        realms.insert("realm-b".to_string(), realm(None, &[("premium", 7)]));
        let l = limiter(UserLimitConfig {
            default: None,
            realms,
        });
        // Same role name resolves to the *user's* realm ceiling.
        assert_eq!(
            l.resolve(&user("realm-a", "alice", &["premium"]))
                .unwrap()
                .1,
            100
        );
        assert_eq!(
            l.resolve(&user("realm-b", "bob", &["premium"])).unwrap().1,
            7
        );
    }

    #[test]
    fn max_over_all_candidates() {
        let mut realms = HashMap::new();
        realms.insert("ecmwf".to_string(), realm(Some(20), &[("premium", 100)]));
        let l = limiter(UserLimitConfig {
            default: Some(4),
            realms,
        });
        assert_eq!(
            l.resolve(&user("ecmwf", "alice", &["premium"])).unwrap().1,
            100
        );
    }

    #[test]
    fn unidentifiable_user_resolves_none() {
        let l = limiter(UserLimitConfig {
            default: Some(4),
            realms: HashMap::new(),
        });
        // Missing username.
        assert_eq!(l.resolve(&json!({ "auth": { "realm": "ecmwf" } })), None);
        // Missing realm.
        assert_eq!(l.resolve(&json!({ "auth": { "username": "alice" } })), None);
        // Non-string realm.
        assert_eq!(
            l.resolve(&json!({ "auth": { "realm": 1, "username": "alice" } })),
            None
        );
        // No auth at all.
        assert_eq!(l.resolve(&json!({})), None);
    }

    #[test]
    fn identifiable_no_block_no_global_resolves_none() {
        let mut realms = HashMap::new();
        realms.insert("ecmwf".to_string(), realm(Some(20), &[]));
        let l = limiter(UserLimitConfig {
            default: None,
            realms,
        });
        // User in a realm with no block and no global default -> not limited.
        assert_eq!(l.resolve(&user("other", "bob", &[])), None);
    }

    #[test]
    fn role_only_realm_block_with_no_match_resolves_none() {
        let mut realms = HashMap::new();
        realms.insert("ecmwf".to_string(), realm(None, &[("premium", 100)]));
        let l = limiter(UserLimitConfig {
            default: None,
            realms,
        });
        // In-realm user with no matching role and no realm/global default.
        assert_eq!(l.resolve(&user("ecmwf", "alice", &["basic"])), None);
        // Matching role is still capped.
        assert_eq!(
            l.resolve(&user("ecmwf", "alice", &["premium"])).unwrap().1,
            100
        );
    }

    #[test]
    fn malformed_roles_never_panic_and_are_ignored() {
        let mut realms = HashMap::new();
        realms.insert("ecmwf".to_string(), realm(Some(20), &[("premium", 100)]));
        let l = limiter(UserLimitConfig {
            default: Some(4),
            realms,
        });
        // roles is not an array -> ignored, falls back to realm default.
        let u = json!({ "auth": { "realm": "ecmwf", "username": "alice", "roles": "premium" } });
        assert_eq!(l.resolve(&u).unwrap().1, 20);
        // roles array with non-string entries -> those are skipped.
        let u = json!({ "auth": { "realm": "ecmwf", "username": "alice", "roles": [1, true, "premium"] } });
        assert_eq!(l.resolve(&u).unwrap().1, 100);
    }

    #[test]
    fn zero_ceiling_is_a_deny_not_none() {
        // A resolved ceiling of 0 (deny-all) must be returned as Some(_, 0),
        // distinct from None (unlimited/fail-open). A matching role raises it.
        let mut realms = HashMap::new();
        realms.insert("test".to_string(), realm(None, &[("admin", 2)]));
        let l = limiter(UserLimitConfig {
            default: Some(0),
            realms,
        });
        // Non-admin: deny-all, but still an explicit ceiling of 0 (not None).
        assert_eq!(
            l.resolve(&user("test", "bob", &[])),
            Some(("test\u{1f}bob".to_string(), 0))
        );
        // Admin role raises the ceiling above the 0 default.
        assert_eq!(l.resolve(&user("test", "ada", &["admin"])).unwrap().1, 2);
    }
}

#[cfg(test)]
mod queued_cleanup_tests {
    use super::*;
    use crate::bits::Bits;
    use crate::db::UserLimitStore;
    use crate::db::memory::MemoryStore;
    use crate::routing::switch::Switch;
    use serde_json::json;

    struct DormantExecutor;

    impl<T: Send + 'static> Executor<T> for DormantExecutor {
        fn start_scheduler(
            &self,
            _queue: Arc<dyn Queue>,
            _pending: Arc<PendingMap<T>>,
        ) -> Result<(), String> {
            Ok(())
        }
    }

    fn user_job(id: &str) -> Job {
        let mut job = Job::new_with_id(id.to_string(), json!({}));
        *job.user_mut() = json!({
            "auth": { "realm": "test", "username": "alice", "roles": [] }
        });
        job
    }

    fn limited_dispatcher(
        queue: Arc<dyn Queue>,
        store: Option<Arc<dyn crate::db::PersistenceStore>>,
    ) -> Dispatcher<()> {
        Dispatcher::new(queue, Arc::new(DormantExecutor), 1)
            .unwrap()
            .with_user_limit(
                Some(UserLimitConfig {
                    default: Some(1),
                    realms: HashMap::new(),
                }),
                "target:test",
                "broker-0",
                store,
            )
    }

    async fn wait_for(mut predicate: impl FnMut() -> bool) {
        tokio::time::timeout(Duration::from_secs(1), async {
            while !predicate() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("condition was not met");
    }

    fn test_bits(reconnect_buffer: Duration) -> Bits {
        let mut bits = Bits::from_router_for_tests(
            Switch::new(vec![]),
            "bol-dev-0".to_string(),
            "http://127.0.0.1:1/job".to_string(),
            Duration::from_millis(10),
            None,
            None,
            Duration::from_secs(60),
        );
        bits.submit_context.reconnect_buffer = reconnect_buffer;
        bits
    }

    #[tokio::test]
    async fn queued_cancel_releases_user_slot_and_permit_before_fifo_tombstone_is_drained() {
        let queue: Arc<dyn Queue> = Arc::new(FifoQueue::new());
        let dispatcher = limited_dispatcher(queue.clone(), None);

        let first = user_job("first");
        let first_task = tokio::spawn(dispatcher.dispatch(
            &first,
            DispatchGuard::Cancelled,
            Box::pin(async { Ok(()) }),
        ));
        wait_for(|| dispatcher.pending.lock().unwrap().contains_key("first")).await;

        first.request_cancel();
        assert!(matches!(
            tokio::time::timeout(Duration::from_millis(200), first_task)
                .await
                .unwrap()
                .unwrap(),
            Err(ActionError::Cancelled)
        ));
        assert_eq!(dispatcher.admission.available_permits(), 1);

        let second = user_job("second");
        let second_task = tokio::spawn(dispatcher.dispatch(
            &second,
            DispatchGuard::Cancelled,
            Box::pin(async { Ok(()) }),
        ));
        wait_for(|| dispatcher.pending.lock().unwrap().contains_key("second")).await;

        let stale = queue.dequeue().await.unwrap();
        assert_eq!(stale.id, "first");
        assert!(
            dispatcher
                .pending
                .lock()
                .unwrap()
                .remove(&stale.id)
                .is_none(),
            "cancelled queue entry must be a harmless tombstone"
        );

        let live = queue.dequeue().await.unwrap();
        assert_eq!(live.id, "second");
        let (_guard, work, reply_tx, permit, _) =
            dispatcher.pending.lock().unwrap().remove(&live.id).unwrap();
        drop(permit);
        let result = work.await;
        reply_tx.send(result).unwrap();
        assert!(second_task.await.unwrap().is_ok());
    }

    #[tokio::test]
    async fn queued_cancel_releases_persistence_backed_user_slot() {
        let queue: Arc<dyn Queue> = Arc::new(FifoQueue::new());
        let store = Arc::new(MemoryStore::new());
        let persistence: Arc<dyn crate::db::PersistenceStore> = store.clone();
        let dispatcher = limited_dispatcher(queue, Some(persistence));

        let first = user_job("stored-first");
        let task = tokio::spawn(dispatcher.dispatch(
            &first,
            DispatchGuard::Cancelled,
            Box::pin(async { Ok(()) }),
        ));
        wait_for(|| {
            dispatcher
                .pending
                .lock()
                .unwrap()
                .contains_key("stored-first")
        })
        .await;
        assert_eq!(
            store
                .list_user_slots("target:test", "test\u{1f}alice")
                .await
                .unwrap()
                .len(),
            1
        );

        first.request_cancel();
        assert!(matches!(task.await.unwrap(), Err(ActionError::Cancelled)));
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if store
                    .list_user_slots("target:test", "test\u{1f}alice")
                    .await
                    .unwrap()
                    .is_empty()
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("asynchronous store slot release did not complete");

        let second = user_job("stored-second");
        let second_task = tokio::spawn(dispatcher.dispatch(
            &second,
            DispatchGuard::Cancelled,
            Box::pin(async { Ok(()) }),
        ));
        wait_for(|| {
            dispatcher
                .pending
                .lock()
                .unwrap()
                .contains_key("stored-second")
        })
        .await;
        second.request_cancel();
        assert!(matches!(
            second_task.await.unwrap(),
            Err(ActionError::Cancelled)
        ));
    }

    #[tokio::test]
    async fn cancellation_before_pending_insert_is_observed_without_a_missed_wakeup() {
        let queue: Arc<dyn Queue> = Arc::new(FifoQueue::new());
        let dispatcher = limited_dispatcher(queue, None);
        let job = user_job("already-cancelled");
        job.request_cancel();

        let result = dispatcher
            .dispatch(&job, DispatchGuard::Cancelled, Box::pin(async { Ok(()) }))
            .await;
        assert!(matches!(result, Err(ActionError::Cancelled)));
        assert!(dispatcher.pending.lock().unwrap().is_empty());
        assert_eq!(dispatcher.admission.available_permits(), 1);
    }

    #[tokio::test]
    async fn cost_weighted_queue_skips_cancelled_tombstone() {
        let queue: Arc<dyn Queue> = Arc::new(CostWeightedQueue::new());
        let dispatcher = limited_dispatcher(queue.clone(), None);
        let mut job = user_job("weighted-cancelled");
        job.metadata_mut()["cost"] = json!(7);
        job.set_reconnect_deadline_for_test(Instant::now() + Duration::from_secs(1));

        let task = tokio::spawn(dispatcher.dispatch(
            &job,
            DispatchGuard::CancelledOrClientGone,
            Box::pin(async { Ok(()) }),
        ));
        wait_for(|| {
            dispatcher
                .pending
                .lock()
                .unwrap()
                .contains_key("weighted-cancelled")
        })
        .await;
        job.request_cancel();
        assert!(matches!(task.await.unwrap(), Err(ActionError::Cancelled)));

        let stale = queue.dequeue().await.unwrap();
        assert_eq!(stale.id, "weighted-cancelled");
        assert!(
            dispatcher
                .pending
                .lock()
                .unwrap()
                .remove(&stale.id)
                .is_none()
        );
    }

    #[tokio::test]
    async fn poll_submit_presence_and_disconnect_deadline_control_queued_cleanup() {
        let reconnect_buffer = Duration::from_millis(30);
        let bits = Arc::new(test_bits(reconnect_buffer));
        let job = Arc::new(user_job("submit-poller"));
        job.set_reconnect_deadline_for_test(Instant::now());
        bits.submit_context.jobs.insert(job.id.clone(), job.clone());

        let poll_bits = bits.clone();
        let submit_poll = tokio::spawn(async move {
            poll_bits
                .poll_submit("submit-poller", Duration::from_secs(1))
                .await
        });
        wait_for(|| job.active_pollers.load(Ordering::Acquire) == 1).await;

        let queue: Arc<dyn Queue> = Arc::new(FifoQueue::new());
        let dispatcher = limited_dispatcher(queue, None);
        let dispatch_task = tokio::spawn(dispatcher.dispatch(
            &job,
            DispatchGuard::CancelledOrClientGone,
            Box::pin(async { Ok(()) }),
        ));
        wait_for(|| {
            dispatcher
                .pending
                .lock()
                .unwrap()
                .contains_key("submit-poller")
        })
        .await;
        tokio::time::sleep(reconnect_buffer * 2).await;
        assert!(
            !dispatch_task.is_finished(),
            "the live submit poll must count as client presence"
        );

        submit_poll.abort();
        assert!(submit_poll.await.unwrap_err().is_cancelled());
        assert!(matches!(
            tokio::time::timeout(reconnect_buffer * 4, dispatch_task)
                .await
                .unwrap()
                .unwrap(),
            Err(ActionError::ClientGone)
        ));
        assert_eq!(dispatcher.admission.available_permits(), 1);
    }

    #[tokio::test]
    async fn normal_poll_reconnect_inside_buffer_prevents_abandonment() {
        let reconnect_buffer = Duration::from_millis(80);
        let bits = Arc::new(test_bits(reconnect_buffer));
        let job = Arc::new(user_job("reconnected"));
        bits.submit_context.jobs.insert(job.id.clone(), job.clone());

        let submit_bits = bits.clone();
        let submit_poll = tokio::spawn(async move {
            submit_bits
                .poll_submit("reconnected", Duration::from_secs(1))
                .await
        });
        wait_for(|| job.active_pollers.load(Ordering::Acquire) == 1).await;

        let queue: Arc<dyn Queue> = Arc::new(FifoQueue::new());
        let dispatcher = limited_dispatcher(queue, None);
        let dispatch_task = tokio::spawn(dispatcher.dispatch(
            &job,
            DispatchGuard::CancelledOrClientGone,
            Box::pin(async { Ok(()) }),
        ));

        submit_poll.abort();
        assert!(submit_poll.await.unwrap_err().is_cancelled());
        wait_for(|| job.active_pollers.load(Ordering::Acquire) == 0).await;
        tokio::time::sleep(reconnect_buffer / 4).await;

        let get_bits = bits.clone();
        let get_poll = tokio::spawn(async move {
            get_bits
                .poll("reconnected", Some(Duration::from_secs(1)))
                .await
        });
        wait_for(|| job.active_pollers.load(Ordering::Acquire) == 1).await;
        tokio::time::sleep(reconnect_buffer).await;
        assert!(
            !dispatch_task.is_finished(),
            "a normal poll reconnect must supersede the previous deadline"
        );

        job.request_cancel();
        assert!(matches!(
            dispatch_task.await.unwrap(),
            Err(ActionError::Cancelled)
        ));
        get_poll.abort();
        assert!(get_poll.await.unwrap_err().is_cancelled());
    }
}
