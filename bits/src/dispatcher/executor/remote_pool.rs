// SPDX-FileCopyrightText: 2026 European Centre for Medium-Range Weather Forecasts (ECMWF)
//
// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::{
    Json, Router,
    extract::{FromRef, Path, Query, State},
    http::{StatusCode, header},
    routing::{get, post},
};
use bytes::Bytes;
use dashmap::DashMap;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};

use crate::actions::{ActionError, TargetResult};
use crate::dispatcher::queue::{Queue, WorkerClass};
use crate::dispatcher::{DispatchGuard, Executor, PendingMap};
use crate::metrics;
use crate::result::JobResult;
use crate::worker_server::WorkerServer;

fn default_heartbeat_timeout_secs() -> f64 {
    60.0
}

/// Configuration for the remote-pool executor.
#[derive(Debug, Clone, serde::Serialize)]
pub struct RemotePoolConfig {
    /// Seconds without a heartbeat before an in-progress job is evicted.
    /// Fractional values are supported (e.g. 0.1 for 100 ms).
    pub heartbeat_timeout_secs: f64,
}

impl<'de> serde::Deserialize<'de> for RemotePoolConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use serde::de::{self, MapAccess, Visitor};
        use std::fmt;

        struct RemotePoolConfigVisitor;

        impl<'de> Visitor<'de> for RemotePoolConfigVisitor {
            type Value = RemotePoolConfig;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a RemotePoolConfig object")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut heartbeat_timeout_secs = None;

                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "heartbeat_timeout_secs" => {
                            if heartbeat_timeout_secs.is_some() {
                                return Err(de::Error::duplicate_field("heartbeat_timeout_secs"));
                            }
                            heartbeat_timeout_secs = Some(map.next_value()?);
                        }
                        "bind" => {
                            return Err(de::Error::custom(
                                "remote_pool.bind has been removed; configure host and port at bits.worker_server instead",
                            ));
                        }
                        _ => {
                            return Err(de::Error::unknown_field(
                                &key,
                                &["heartbeat_timeout_secs"],
                            ));
                        }
                    }
                }

                Ok(RemotePoolConfig {
                    heartbeat_timeout_secs: heartbeat_timeout_secs
                        .unwrap_or_else(default_heartbeat_timeout_secs),
                })
            }
        }

        deserializer.deserialize_map(RemotePoolConfigVisitor)
    }
}

// ─── worker outcome ───────────────────────────────────────────────────────────

enum WorkerOutcome {
    Complete {
        content_type: String,
        size: i64,
        stream: Box<dyn futures::Stream<Item = Result<Bytes, std::io::Error>> + Send + Unpin>,
    },
    Redirect {
        location: String,
        message: String,
        content_type: Option<String>,
        content_length: Option<u64>,
    },
    Reject {
        reason: String,
    },
    Error {
        message: String,
    },
}

// ─── shared state ─────────────────────────────────────────────────────────────

struct InProgressJob {
    result_tx: oneshot::Sender<WorkerOutcome>,
    last_heartbeat: Instant,
}

/// State shared between the HTTP handlers and the executor.
///
/// Holds references to the dispatcher queue and pending map. The `/work`
/// handler calls `queue.dequeue_for()` directly when a worker polls.
struct RemotePoolState {
    queue: Arc<dyn Queue>,
    /// Pending map holding work futures and reply channels, keyed by job ID.
    /// The `/work` handler removes the entry after dequeue to drop the local
    /// work future (remote workers do all work externally). The reply channel
    /// is moved to `in_progress` so completion handlers can send back results.
    pending: Arc<PendingMap<TargetResult>>,
    in_progress: DashMap<String, InProgressJob>,
    heartbeat_timeout: Duration,
    callback_url: Option<String>,
}

/// Router state: the pool's shared state plus who is asking for work. Each
/// worker-facing path (the pool's own, and one per reserved pool) gets its own
/// handle over the same `RemotePoolState`; only `/work` looks at the class.
#[derive(Clone)]
struct PoolHandle {
    state: Arc<RemotePoolState>,
    class: WorkerClass,
    pool: Arc<str>,
}

impl FromRef<PoolHandle> for Arc<RemotePoolState> {
    fn from_ref(handle: &PoolHandle) -> Self {
        Arc::clone(&handle.state)
    }
}

fn pool_router(handle: PoolHandle) -> Router {
    Router::new()
        .route("/work", get(handle_get_work))
        .route("/heartbeat/{job_id}", post(handle_heartbeat))
        .route("/complete/data/{job_id}", post(handle_complete_data))
        .route(
            "/complete/redirect/{job_id}",
            post(handle_complete_redirect),
        )
        .route("/complete/reject/{job_id}", post(handle_complete_reject))
        .route("/complete/error/{job_id}", post(handle_complete_error))
        .with_state(handle)
}

// ─── HTTP request / response types ────────────────────────────────────────────

#[derive(Deserialize)]
struct PollParams {
    #[serde(default = "default_timeout_ms")]
    timeout_ms: u64,
}

fn default_timeout_ms() -> u64 {
    30_000
}

/// Returned to the worker on a successful `GET /work` poll.
#[derive(Serialize)]
struct WorkResponse {
    job_id: String,
    request: serde_json::Value,
    user: std::sync::Arc<serde_json::Value>,
    metadata: std::sync::Arc<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    callback_url: Option<String>,
}

#[derive(Deserialize)]
struct RedirectRequest {
    location: String,
    #[serde(default)]
    message: String,
    #[serde(default)]
    content_type: Option<String>,
    #[serde(default)]
    content_length: Option<u64>,
}

#[derive(Deserialize)]
struct RejectRequest {
    reason: String,
}

#[derive(Deserialize)]
struct ErrorRequest {
    message: String,
}

// ─── axum handlers ────────────────────────────────────────────────────────────

/// Long-poll endpoint. Blocks until a job is dequeued or `timeout_ms` elapses.
/// Returns 200 + job JSON, or 204 No Content on timeout.
///
/// This handler directly calls `queue.dequeue_for()` — the queue determines ordering.
/// After dequeue, it resolves the pending entry (dropping the local work future,
/// since remote workers do all work externally) and moves the reply channel into
/// `in_progress`.
async fn handle_get_work(
    State(PoolHandle { state, class, pool }): State<PoolHandle>,
    Query(params): Query<PollParams>,
) -> Result<Json<WorkResponse>, StatusCode> {
    metrics::ensure_lane_gauges();
    let timeout = Duration::from_millis(params.timeout_ms);

    let job = tokio::select! {
        biased;
        result = state.queue.dequeue_for(class) => {
            match result {
                Some(job) => job,
                None => return Err(StatusCode::NO_CONTENT),
            }
        }
        _ = tokio::time::sleep(timeout) => {
            return Err(StatusCode::NO_CONTENT);
        }
    };

    // Resolve the pending entry for this job.
    let item = state
        .pending
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .remove(&job.id);
    let Some((guard, _work, reply_tx, permit, enqueued_at)) = item else {
        // Caller cancelled before the work handler picked it up — skip.
        // Return 204 to tell the worker to poll again.
        return Err(StatusCode::NO_CONTENT);
    };
    drop(permit);
    metrics::record_queue_dequeued(enqueued_at);

    if reply_tx.is_closed() {
        // Caller cancelled — drop.
        return Err(StatusCode::NO_CONTENT);
    }

    match guard {
        DispatchGuard::None => {}
        DispatchGuard::Cancelled => {
            if job.is_cancelled() {
                if reply_tx.send(Err(ActionError::Cancelled)).is_err() {
                    tracing::debug!(request.id = %job.id, "cancelled job: caller already dropped");
                }
                return Err(StatusCode::NO_CONTENT);
            }
        }
        DispatchGuard::CancelledOrClientGone => {
            if job.is_cancelled() {
                if reply_tx.send(Err(ActionError::Cancelled)).is_err() {
                    tracing::debug!(request.id = %job.id, "cancelled job: caller already dropped");
                }
                return Err(StatusCode::NO_CONTENT);
            }
            if !job.client_present() {
                if reply_tx.send(Err(ActionError::ClientGone)).is_err() {
                    tracing::debug!(request.id = %job.id, "client gone: caller already dropped");
                }
                return Err(StatusCode::NO_CONTENT);
            }
        }
    }

    if let Some(lane) = state.queue.lane_of(&job) {
        metrics::record_lane_pick(&pool, lane, class.as_str(), enqueued_at);
    }

    // Build the one-shot channel for the worker outcome.
    let (outcome_tx, outcome_rx) = oneshot::channel::<WorkerOutcome>();

    state.in_progress.insert(
        job.id.clone(),
        InProgressJob {
            result_tx: outcome_tx,
            last_heartbeat: Instant::now(),
        },
    );
    // This is the first point at which a remote worker owns the job.
    job.mark_processing();

    // Spawn a task that waits for the worker outcome and translates it into
    // the TargetResult sent back to the original dispatcher caller.
    tokio::spawn(async move {
        let result = match outcome_rx.await {
            Ok(outcome) => match outcome {
                WorkerOutcome::Complete {
                    content_type,
                    size,
                    stream,
                } => Ok(TargetResult::Complete(JobResult::Success {
                    content_type,
                    size,
                    stream,
                })),
                WorkerOutcome::Redirect {
                    location,
                    message,
                    content_type,
                    content_length,
                } => Ok(TargetResult::Complete(JobResult::Redirect {
                    location,
                    message,
                    content_type,
                    content_length,
                })),
                WorkerOutcome::Reject { reason } => Ok(TargetResult::Reject {
                    reason,
                    silent: true,
                }),
                WorkerOutcome::Error { message } => {
                    Ok(TargetResult::Complete(JobResult::Error { message }))
                }
            },
            Err(_) => Err(ActionError::ResourceError(
                "worker heartbeat timeout or disconnect".into(),
            )),
        };
        if reply_tx.send(result).is_err() {
            tracing::debug!("remote_pool: caller dropped before worker result delivery");
        }
    });

    let resp = WorkResponse {
        job_id: job.id.clone(),
        request: job.request.clone(),
        user: job.user.clone(),
        metadata: job.metadata.clone(),
        callback_url: state.callback_url.clone(),
    };

    Ok(Json(resp))
}

/// Heartbeat endpoint. Workers call this periodically to prevent timeout eviction.
async fn handle_heartbeat(
    State(state): State<Arc<RemotePoolState>>,
    Path(job_id): Path<String>,
) -> StatusCode {
    match state.in_progress.get_mut(&job_id) {
        Some(mut entry) => {
            entry.last_heartbeat = Instant::now();
            StatusCode::OK
        }
        None => StatusCode::NOT_FOUND,
    }
}

/// Completion data endpoint. Worker posts the successful response body as a
/// streaming HTTP request body; the waiting caller receives a
/// streaming `JobResult::Success`.
async fn handle_complete_data(
    State(state): State<Arc<RemotePoolState>>,
    Path(job_id): Path<String>,
    request: axum::extract::Request,
) -> StatusCode {
    match state.in_progress.remove(&job_id) {
        Some((_, entry)) => {
            let content_type = match request.headers().get(header::CONTENT_TYPE) {
                Some(value) => match value.to_str() {
                    Ok(s) => s.to_string(),
                    Err(err) => {
                        tracing::warn!(
                            request.id = %job_id,
                            error = %err,
                            "content-type header has invalid value; using default"
                        );
                        "application/octet-stream".to_string()
                    }
                },
                None => "application/octet-stream".to_string(),
            };
            let size = match request.headers().get(header::CONTENT_LENGTH) {
                Some(value) => match value.to_str() {
                    Ok(s) => match s.parse::<i64>() {
                        Ok(n) if n >= 0 => n,
                        Ok(n) => {
                            tracing::warn!(
                                request.id = %job_id,
                                raw_value = n,
                                "content-length header is negative; using default"
                            );
                            -1
                        }
                        Err(err) => {
                            tracing::warn!(
                                request.id = %job_id,
                                raw_value = %s,
                                error = %err,
                                "content-length header is not a valid number; using default"
                            );
                            -1
                        }
                    },
                    Err(err) => {
                        tracing::warn!(
                            request.id = %job_id,
                            error = %err,
                            "content-length header has invalid value; using default"
                        );
                        -1
                    }
                },
                None => -1,
            };

            let (tx, rx) = mpsc::channel::<Result<Bytes, std::io::Error>>(16);
            let mut body = request.into_body().into_data_stream();
            tokio::spawn(async move {
                while let Some(frame) = body.next().await {
                    match frame {
                        Ok(bytes) => {
                            if tx.send(Ok(bytes)).await.is_err() {
                                break;
                            }
                        }
                        Err(err) => {
                            let _ = tx.send(Err(std::io::Error::other(err.to_string()))).await;
                            break;
                        }
                    }
                }
            });

            let outcome = WorkerOutcome::Complete {
                content_type,
                size,
                stream: Box::new(tokio_stream::wrappers::ReceiverStream::new(rx)),
            };
            if entry.result_tx.send(outcome).is_err() {
                tracing::debug!(job_id, "remote_pool: data completion dropped; caller gone");
            }
            StatusCode::OK
        }
        None => StatusCode::NOT_FOUND,
    }
}

async fn handle_complete_redirect(
    State(state): State<Arc<RemotePoolState>>,
    Path(job_id): Path<String>,
    Json(req): Json<RedirectRequest>,
) -> StatusCode {
    match state.in_progress.remove(&job_id) {
        Some((_, entry)) => {
            if entry
                .result_tx
                .send(WorkerOutcome::Redirect {
                    location: req.location,
                    message: req.message,
                    content_type: req.content_type,
                    content_length: req.content_length,
                })
                .is_err()
            {
                tracing::debug!(
                    job_id,
                    "remote_pool: redirect completion dropped; caller gone"
                );
            }
            StatusCode::OK
        }
        None => StatusCode::NOT_FOUND,
    }
}

async fn handle_complete_reject(
    State(state): State<Arc<RemotePoolState>>,
    Path(job_id): Path<String>,
    Json(req): Json<RejectRequest>,
) -> StatusCode {
    match state.in_progress.remove(&job_id) {
        Some((_, entry)) => {
            if entry
                .result_tx
                .send(WorkerOutcome::Reject { reason: req.reason })
                .is_err()
            {
                tracing::debug!(
                    job_id,
                    "remote_pool: reject completion dropped; caller gone"
                );
            }
            StatusCode::OK
        }
        None => StatusCode::NOT_FOUND,
    }
}

async fn handle_complete_error(
    State(state): State<Arc<RemotePoolState>>,
    Path(job_id): Path<String>,
    Json(req): Json<ErrorRequest>,
) -> StatusCode {
    match state.in_progress.remove(&job_id) {
        Some((_, entry)) => {
            if entry
                .result_tx
                .send(WorkerOutcome::Error {
                    message: req.message,
                })
                .is_err()
            {
                tracing::debug!(job_id, "remote_pool: error completion dropped; caller gone");
            }
            StatusCode::OK
        }
        None => StatusCode::NOT_FOUND,
    }
}

// ─── executor ─────────────────────────────────────────────────────────────────

/// Dispatches jobs to external workers via HTTP long-poll.
///
/// On `start_scheduler`, this spawns an axum HTTP server with endpoints:
///
/// - `GET  /work?timeout_ms=N`   — long-poll; directly dequeues from the
///   dispatcher queue, drops the local work future, and returns job JSON.
///   Returns 204 on timeout.
/// - `POST /heartbeat/{job_id}`  — worker keepalive; resets the heartbeat timer.
/// - `POST /complete/data/{job_id}`     — worker streams the successful body.
/// - `POST /complete/redirect/{job_id}` — worker posts redirect JSON.
/// - `POST /complete/reject/{job_id}`   — worker posts reject JSON.
/// - `POST /complete/error/{job_id}`    — worker posts error JSON.
///
/// A background reaper task evicts jobs whose heartbeat has expired, which
/// causes the suspended caller to receive a `ResourceError`.
///
/// This executor must always be paired with a `remote` target action.
pub struct RemotePoolExecutor {
    pool_name: String,
    heartbeat_timeout: Duration,
    worker_server: Arc<WorkerServer>,
    callback_url: Option<String>,
    reserved_pools: Vec<String>,
}

impl RemotePoolExecutor {
    pub fn new(
        pool_name: &str,
        heartbeat_timeout: Duration,
        worker_server: Arc<WorkerServer>,
    ) -> Self {
        Self {
            pool_name: pool_name.to_string(),
            heartbeat_timeout,
            worker_server,
            callback_url: None,
            reserved_pools: Vec::new(),
        }
    }

    /// Extra worker-pool names that share this pool's queue and job state but
    /// whose workers take only priority-lane jobs (needs a lanes queue).
    pub fn with_reserved_pools(mut self, reserved_pools: Vec<String>) -> Self {
        self.reserved_pools = reserved_pools;
        self
    }

    pub fn with_callback_url(mut self, callback_url: Option<String>) -> Self {
        self.callback_url = callback_url;
        self
    }
}

impl Executor<TargetResult> for RemotePoolExecutor {
    fn start_scheduler(
        &self,
        queue: Arc<dyn Queue>,
        pending: Arc<PendingMap<TargetResult>>,
    ) -> Result<(), String> {
        let has_lanes = queue.lane_stats().is_some();
        if !self.reserved_pools.is_empty() && !has_lanes {
            return Err("remote_pool: reserved_pools needs a `lanes` queue".to_string());
        }
        let lane_queue = has_lanes.then(|| Arc::downgrade(&queue));

        let state = Arc::new(RemotePoolState {
            queue,
            pending,
            in_progress: DashMap::new(),
            heartbeat_timeout: self.heartbeat_timeout,
            callback_url: self.callback_url.clone(),
        });

        // Metrics are labelled with the pool's own name and the worker class, so
        // reserved paths aggregate with the pool they belong to.
        let handle = |class: WorkerClass| PoolHandle {
            state: Arc::clone(&state),
            class,
            pool: Arc::from(self.pool_name.as_str()),
        };

        let mut routers = vec![(
            self.pool_name.clone(),
            pool_router(handle(WorkerClass::General)),
        )];
        for name in &self.reserved_pools {
            routers.push((name.clone(), pool_router(handle(WorkerClass::Reserved))));
        }
        // The pool's own path keeps its replace-on-register behaviour; reserved
        // paths must be free, and nothing is registered unless all of them are.
        self.worker_server
            .register_pool_with_reserved(routers)
            .map_err(|e| {
                format!(
                    "remote_pool: failed to register pool '{}': {e}",
                    self.pool_name
                )
            })?;
        if let Some(queue) = lane_queue {
            metrics::register_lane_queue(&self.pool_name, queue);
        }

        // Heartbeat reaper task.
        let heartbeat_timeout = self.heartbeat_timeout;
        let reaper_state = Arc::clone(&state);
        let mut shutdown_rx = self.worker_server.shutdown_rx();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(heartbeat_timeout / 2);
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        let now = Instant::now();
                        reaper_state.in_progress.retain(|job_id, entry| {
                            let alive =
                                now.duration_since(entry.last_heartbeat) < reaper_state.heartbeat_timeout;
                            if !alive {
                                tracing::warn!(
                                    job_id,
                                    "remote_pool: evicting job due to heartbeat timeout"
                                );
                            }
                            alive
                        });
                    }
                    _ = shutdown_rx.wait_for(|&v| v) => {
                        // Drain in-progress jobs so waiting callers resolve
                        // instead of hanging until the heartbeat timeout.
                        let ids: Vec<String> = reaper_state
                            .in_progress
                            .iter()
                            .map(|e| e.key().clone())
                            .collect();
                        for id in ids {
                            reaper_state.in_progress.remove(&id);
                        }
                        break;
                    }
                }
            }
        });
        Ok(())
    }
}
