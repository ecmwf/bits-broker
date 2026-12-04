// SPDX-FileCopyrightText: 2026 European Centre for Medium-Range Weather Forecasts (ECMWF)
//
// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, VecDeque};
use std::sync::Mutex;

use async_trait::async_trait;
use tokio::sync::oneshot;

use super::{Queue, WorkerClass};
use crate::job::Job;

/// Default for [`LanesConfig::max_priority_streak`].
pub const DEFAULT_MAX_PRIORITY_STREAK: usize = 8;

const PRIORITY: usize = 0;
const NORMAL: usize = 1;

/// Configuration for [`LaneQueue`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LanesConfig {
    /// General workers take at most this many priority jobs in a row while a
    /// normal job is waiting, then take one normal job. Must be at least 1.
    #[serde(default = "default_max_priority_streak")]
    pub max_priority_streak: usize,
    /// Realm to roles. A job whose user (`auth.realm`, `auth.roles`) holds any
    /// listed role of its own realm goes to the priority lane; everything else
    /// goes to the normal lane.
    pub priority_roles: BTreeMap<String, Vec<String>>,
    /// Extra worker-pool names for reserved workers. Workers that poll
    /// `/{name}/work` instead of `/{pool}/work` share this pool's queue and job
    /// state but take only priority jobs. Only valid on `type: remote` targets.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reserved_pools: Vec<String>,
}

fn default_max_priority_streak() -> usize {
    DEFAULT_MAX_PRIORITY_STREAK
}

impl LanesConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.max_priority_streak == 0 {
            return Err("max_priority_streak must be at least 1".to_string());
        }
        if self.priority_roles.is_empty() || self.priority_roles.values().any(|r| r.is_empty()) {
            return Err(
                "priority_roles must list at least one role for each realm (and at least one realm)"
                    .to_string(),
            );
        }
        let mut seen = std::collections::HashSet::new();
        for name in &self.reserved_pools {
            crate::worker_server::validate_pool_name(name)
                .map_err(|e| format!("reserved_pools: {e}"))?;
            if !seen.insert(name.as_str()) {
                return Err(format!("reserved_pools: '{name}' is listed twice"));
            }
        }
        Ok(())
    }

    fn is_priority(&self, user: &serde_json::Value) -> bool {
        let Some(realm) = user.pointer("/auth/realm").and_then(|v| v.as_str()) else {
            return false;
        };
        let Some(wanted) = self.priority_roles.get(realm) else {
            return false;
        };
        user.pointer("/auth/roles")
            .and_then(|v| v.as_array())
            .is_some_and(|roles| {
                roles
                    .iter()
                    .filter_map(|r| r.as_str())
                    .any(|r| wanted.iter().any(|w| w == r))
            })
    }
}

struct Waiter {
    id: u64,
    tx: oneshot::Sender<()>,
}

struct State {
    lanes: [VecDeque<Job>; 2],
    waiters: [VecDeque<Waiter>; 2],
    /// Consecutive priority picks by general workers while the normal lane was non-empty.
    streak: usize,
    next_waiter_id: u64,
    closed: bool,
}

fn class_index(class: WorkerClass) -> usize {
    match class {
        WorkerClass::General => 0,
        WorkerClass::Reserved => 1,
    }
}

impl State {
    fn pick(&mut self, class: WorkerClass, max_streak: usize) -> Option<Job> {
        match class {
            WorkerClass::Reserved => self.lanes[PRIORITY].pop_front(),
            WorkerClass::General => {
                let prefer_normal = self.lanes[PRIORITY].is_empty()
                    || (self.streak >= max_streak && !self.lanes[NORMAL].is_empty());
                if prefer_normal && let Some(job) = self.lanes[NORMAL].pop_front() {
                    self.streak = 0;
                    return Some(job);
                }
                let job = self.lanes[PRIORITY].pop_front()?;
                if self.lanes[NORMAL].is_empty() {
                    self.streak = 0;
                } else {
                    self.streak += 1;
                }
                Some(job)
            }
        }
    }

    /// Hand a wake-up to one parked waiter of `class`. The waiter is removed from
    /// the list, so the lists only ever hold waiters that have not been woken.
    fn wake(&mut self, class: WorkerClass) -> bool {
        let list = &mut self.waiters[class_index(class)];
        // Newest first: it has the most poll time left.
        while let Some(w) = list.pop_back() {
            if w.tx.send(()).is_ok() {
                return true;
            }
        }
        false
    }

    /// Wake one parked waiter that can take the work left in the queue.
    /// Reserved workers are preferred for priority work so general capacity is
    /// kept for normal jobs.
    fn wake_one(&mut self) {
        if !self.lanes[PRIORITY].is_empty() && self.wake(WorkerClass::Reserved) {
            return;
        }
        if self.lanes.iter().any(|l| !l.is_empty()) {
            self.wake(WorkerClass::General);
        }
    }
}

/// A queue with a priority lane and a normal lane, served by two classes of
/// worker (see [`WorkerClass`]).
///
/// - General workers take priority jobs first, but after
///   [`LanesConfig::max_priority_streak`] priority jobs in a row they take one
///   normal job if any is waiting.
/// - Reserved workers take only priority jobs.
///
/// A job leaves a lane only while the caller that returns it holds the state
/// lock, so there is no hand-off window in which a cancelled `dequeue` can lose
/// one. Parked workers are tracked in explicit per-class lists: waking a worker
/// removes it from the list, and a worker that is woken and then cancelled passes
/// the wake on.
pub struct LaneQueue {
    cfg: LanesConfig,
    state: Mutex<State>,
}

impl std::fmt::Debug for LaneQueue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LaneQueue").finish_non_exhaustive()
    }
}

impl LaneQueue {
    pub fn new(cfg: LanesConfig) -> Self {
        Self {
            cfg,
            state: Mutex::new(State {
                lanes: [VecDeque::new(), VecDeque::new()],
                waiters: [VecDeque::new(), VecDeque::new()],
                streak: 0,
                next_waiter_id: 0,
                closed: false,
            }),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Number of jobs waiting in the (priority, normal) lanes.
    #[cfg(test)]
    fn lane_lens(&self) -> (usize, usize) {
        let s = self.lane_stats().expect("lane queue has stats");
        (s.priority_depth, s.normal_depth)
    }

    /// Number of workers currently parked, as (general, reserved).
    #[cfg(test)]
    fn parked(&self) -> (usize, usize) {
        let s = self.lane_stats().expect("lane queue has stats");
        (s.general_parked, s.reserved_parked)
    }
}

/// A snapshot of a [`LaneQueue`] for metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LaneStats {
    pub priority_depth: usize,
    pub normal_depth: usize,
    pub general_parked: usize,
    pub reserved_parked: usize,
}

/// Removes a parked waiter on cancellation. If the waiter was already woken,
/// the wake is passed to another parked worker instead of being lost.
struct ParkGuard<'a> {
    queue: &'a LaneQueue,
    class: usize,
    id: u64,
    armed: bool,
}

impl Drop for ParkGuard<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut st = self.queue.lock();
        if let Some(i) = st.waiters[self.class].iter().position(|w| w.id == self.id) {
            st.waiters[self.class].remove(i);
        } else {
            st.wake_one();
        }
    }
}

#[async_trait]
impl Queue for LaneQueue {
    fn enqueue(&self, job: Job) {
        let lane = if self.cfg.is_priority(&job.user) {
            PRIORITY
        } else {
            NORMAL
        };
        let mut st = self.lock();
        if st.closed {
            tracing::debug!("lane queue closed; job dropped");
            return;
        }
        st.lanes[lane].push_back(job);
        if lane == PRIORITY {
            if !st.wake(WorkerClass::Reserved) {
                st.wake(WorkerClass::General);
            }
        } else {
            st.wake(WorkerClass::General);
        }
    }

    async fn dequeue(&self) -> Option<Job> {
        self.dequeue_for(WorkerClass::General).await
    }

    async fn dequeue_for(&self, class: WorkerClass) -> Option<Job> {
        let idx = class_index(class);
        loop {
            let (rx, mut guard) = {
                let mut st = self.lock();
                if let Some(job) = st.pick(class, self.cfg.max_priority_streak) {
                    // Work may be left for another parked worker.
                    st.wake_one();
                    return Some(job);
                }
                if st.closed {
                    return None;
                }
                let (tx, rx) = oneshot::channel();
                let id = st.next_waiter_id;
                st.next_waiter_id += 1;
                st.waiters[idx].push_back(Waiter { id, tx });
                (
                    rx,
                    ParkGuard {
                        queue: self,
                        class: idx,
                        id,
                        armed: true,
                    },
                )
            };
            // Ok: woken. Err: close() dropped the sender. Either way re-check under the lock.
            let _ = rx.await;
            guard.armed = false;
        }
    }

    fn lane_of(&self, job: &Job) -> Option<&'static str> {
        Some(if self.cfg.is_priority(&job.user) {
            "priority"
        } else {
            "normal"
        })
    }

    fn lane_stats(&self) -> Option<LaneStats> {
        let st = self.lock();
        Some(LaneStats {
            priority_depth: st.lanes[PRIORITY].len(),
            normal_depth: st.lanes[NORMAL].len(),
            general_parked: st.waiters[0].len(),
            reserved_parked: st.waiters[1].len(),
        })
    }

    fn close(&self) {
        let mut st = self.lock();
        st.closed = true;
        // Dropping the senders wakes every parked worker, which then sees `closed`.
        st.waiters[0].clear();
        st.waiters[1].clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::Arc;
    use std::time::Duration;

    fn cfg(streak: usize) -> LanesConfig {
        LanesConfig {
            max_priority_streak: streak,
            priority_roles: BTreeMap::from([("ecmwf".to_string(), vec!["priority".to_string()])]),
            reserved_pools: vec![],
        }
    }

    fn job(n: u64, priority: bool) -> Job {
        let mut j = Job::new(json!({ "n": n }));
        let roles = if priority {
            json!(["priority"])
        } else {
            json!(["other"])
        };
        j.user = Arc::new(json!({"auth": {"realm": "ecmwf", "username": "u", "roles": roles}}));
        j
    }

    fn n(job: &Job) -> u64 {
        job.request["n"].as_u64().unwrap()
    }

    async fn recv(q: &LaneQueue, class: WorkerClass) -> Option<Job> {
        tokio::time::timeout(Duration::from_millis(500), q.dequeue_for(class))
            .await
            .expect("dequeue timed out")
    }

    fn ready(p: std::task::Poll<Option<Job>>) -> Job {
        match p {
            std::task::Poll::Ready(Some(j)) => j,
            other => panic!("expected a job, got {other:?}"),
        }
    }

    async fn settle() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    #[test]
    fn classifies_by_realm_scoped_roles() {
        let c = cfg(8);
        let u = |v: serde_json::Value| v;
        assert!(c.is_priority(&u(
            json!({"auth": {"realm": "ecmwf", "roles": ["priority"]}})
        )));
        assert!(c.is_priority(&u(
            json!({"auth": {"realm": "ecmwf", "roles": ["x", "priority"]}})
        )));
        // Role of another realm does not count; neither does a missing realm/roles.
        assert!(!c.is_priority(&u(json!({"auth": {"realm": "cds", "roles": ["priority"]}}))));
        assert!(!c.is_priority(&u(json!({"auth": {"roles": ["priority"]}}))));
        assert!(!c.is_priority(&u(json!({"auth": {"realm": "ecmwf"}}))));
        assert!(!c.is_priority(&u(json!({"auth": {"realm": "ecmwf", "roles": "priority"}}))));
        assert!(!c.is_priority(&u(json!({}))));
    }

    #[test]
    fn validate_rejects_bad_config() {
        assert!(cfg(8).validate().is_ok());
        assert!(cfg(0).validate().is_err());
        let mut c = cfg(8);
        c.priority_roles.clear();
        assert!(c.validate().is_err());
        let mut c = cfg(8);
        c.priority_roles.insert("cds".into(), vec![]);
        assert!(c.validate().is_err());

        let with_pools = |pools: &[&str]| {
            let mut c = cfg(8);
            c.reserved_pools = pools.iter().map(|s| s.to_string()).collect();
            c.validate()
        };
        assert!(with_pools(&["prio", "prio_2"]).is_ok());
        assert!(with_pools(&["prio", "prio"]).unwrap_err().contains("twice"));
        assert!(with_pools(&["bad/name"]).is_err());
        assert!(with_pools(&[""]).is_err());
    }

    #[tokio::test]
    async fn fifo_within_each_lane() {
        let q = LaneQueue::new(cfg(100));
        for i in 0..3 {
            q.enqueue(job(i, false));
        }
        for i in 10..13 {
            q.enqueue(job(i, true));
        }
        let mut got = vec![];
        for _ in 0..6 {
            got.push(n(&recv(&q, WorkerClass::General).await.unwrap()));
        }
        assert_eq!(got, vec![10, 11, 12, 0, 1, 2]);
    }

    #[tokio::test]
    async fn streak_guard_lets_a_normal_job_through() {
        let q = LaneQueue::new(cfg(2));
        q.enqueue(job(100, false));
        for i in 0..5 {
            q.enqueue(job(i, true));
        }
        let mut got = vec![];
        for _ in 0..6 {
            got.push(n(&recv(&q, WorkerClass::General).await.unwrap()));
        }
        assert_eq!(got, vec![0, 1, 100, 2, 3, 4]);
    }

    #[tokio::test]
    async fn streak_does_not_accumulate_while_normal_lane_is_empty() {
        let q = LaneQueue::new(cfg(2));
        for i in 0..5 {
            q.enqueue(job(i, true));
        }
        for _ in 0..5 {
            recv(&q, WorkerClass::General).await.unwrap();
        }
        // A normal job arriving after a long priority run is not served ahead of
        // a priority job that arrives with it.
        q.enqueue(job(100, false));
        q.enqueue(job(7, true));
        assert_eq!(n(&recv(&q, WorkerClass::General).await.unwrap()), 7);
        assert_eq!(n(&recv(&q, WorkerClass::General).await.unwrap()), 100);
    }

    #[tokio::test]
    async fn reserved_workers_never_take_normal_jobs() {
        let q = LaneQueue::new(cfg(8));
        q.enqueue(job(1, false));
        let none = tokio::time::timeout(
            Duration::from_millis(50),
            q.dequeue_for(WorkerClass::Reserved),
        )
        .await;
        assert!(none.is_err(), "reserved worker must not get a normal job");
        assert_eq!(q.lane_lens(), (0, 1));
        assert_eq!(q.parked(), (0, 0), "timed-out poll must unpark");

        q.enqueue(job(2, true));
        assert_eq!(
            n(&recv(&q, WorkerClass::Reserved).await.unwrap()),
            2,
            "reserved worker takes the priority job"
        );
        assert_eq!(q.lane_lens(), (0, 1));
    }

    #[tokio::test]
    async fn priority_job_prefers_a_parked_reserved_worker() {
        let q = Arc::new(LaneQueue::new(cfg(8)));
        let general = tokio::spawn({
            let q = q.clone();
            async move { q.dequeue_for(WorkerClass::General).await }
        });
        settle().await;
        let reserved = tokio::spawn({
            let q = q.clone();
            async move { q.dequeue_for(WorkerClass::Reserved).await }
        });
        settle().await;
        assert_eq!(q.parked(), (1, 1));

        q.enqueue(job(1, true));
        let got = tokio::time::timeout(Duration::from_millis(500), reserved)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(n(&got), 1);
        assert!(!general.is_finished(), "general worker stays parked");
        general.abort();
    }

    #[tokio::test]
    async fn normal_job_goes_to_general_worker_not_reserved() {
        let q = Arc::new(LaneQueue::new(cfg(8)));
        let reserved = tokio::spawn({
            let q = q.clone();
            async move { q.dequeue_for(WorkerClass::Reserved).await }
        });
        let general = tokio::spawn({
            let q = q.clone();
            async move { q.dequeue_for(WorkerClass::General).await }
        });
        settle().await;
        q.enqueue(job(1, false));
        let got = tokio::time::timeout(Duration::from_millis(500), general)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(n(&got), 1);
        assert!(!reserved.is_finished());
        reserved.abort();
    }

    #[tokio::test]
    async fn burst_of_priority_jobs_wakes_every_capable_worker() {
        let q = Arc::new(LaneQueue::new(cfg(8)));
        let mut tasks = vec![];
        for class in [
            WorkerClass::Reserved,
            WorkerClass::General,
            WorkerClass::General,
            WorkerClass::General,
        ] {
            let q = q.clone();
            tasks.push(tokio::spawn(async move { q.dequeue_for(class).await }));
        }
        settle().await;
        for i in 0..4 {
            q.enqueue(job(i, true));
        }
        let mut got = vec![];
        for t in tasks {
            let j = tokio::time::timeout(Duration::from_millis(500), t)
                .await
                .expect("a parked worker was not woken")
                .unwrap()
                .unwrap();
            got.push(n(&j));
        }
        got.sort_unstable();
        assert_eq!(got, vec![0, 1, 2, 3]);
    }

    #[tokio::test]
    async fn wake_is_passed_on_when_the_woken_worker_is_cancelled() {
        let q = Arc::new(LaneQueue::new(cfg(8)));
        let general = tokio::spawn({
            let q = q.clone();
            async move { q.dequeue_for(WorkerClass::General).await }
        });
        settle().await;

        // Park a reserved worker by hand so it can be dropped after being woken
        // but before it is polled again.
        let mut reserved = Box::pin(q.dequeue_for(WorkerClass::Reserved));
        assert!(futures::poll!(reserved.as_mut()).is_pending());
        assert_eq!(q.parked(), (1, 1));

        q.enqueue(job(1, true)); // wakes the reserved worker
        assert_eq!(q.parked(), (1, 0));
        drop(reserved); // cancelled while woken

        let got = tokio::time::timeout(Duration::from_millis(500), general)
            .await
            .expect("wake was lost")
            .unwrap()
            .unwrap();
        assert_eq!(n(&got), 1);
    }

    #[tokio::test]
    async fn pick_passes_the_baton_when_it_leaves_work_for_another_worker() {
        // N1 wakes G2 (newest general), P1 wakes R1. G2 runs first and takes P1
        // (priority first), leaving N1 behind with R1 woken for nothing. G1 must
        // be woken for N1.
        let q = LaneQueue::new(cfg(8));
        let mut g1 = Box::pin(q.dequeue_for(WorkerClass::General));
        let mut g2 = Box::pin(q.dequeue_for(WorkerClass::General));
        let mut r1 = Box::pin(q.dequeue_for(WorkerClass::Reserved));
        assert!(futures::poll!(g1.as_mut()).is_pending());
        assert!(futures::poll!(g2.as_mut()).is_pending());
        assert!(futures::poll!(r1.as_mut()).is_pending());

        q.enqueue(job(1, false));
        q.enqueue(job(2, true));

        let first = futures::poll!(g2.as_mut());
        assert_eq!(n(&ready(first)), 2);
        assert!(futures::poll!(r1.as_mut()).is_pending());
        let second = futures::poll!(g1.as_mut());
        assert_eq!(
            n(&ready(second)),
            1,
            "normal job left behind with no worker woken for it"
        );
    }

    #[tokio::test]
    async fn cancelled_poll_leaves_no_parked_waiter() {
        let q = LaneQueue::new(cfg(8));
        for class in [WorkerClass::General, WorkerClass::Reserved] {
            let r = tokio::time::timeout(Duration::from_millis(10), q.dequeue_for(class)).await;
            assert!(r.is_err());
        }
        assert_eq!(q.parked(), (0, 0));
    }

    #[tokio::test]
    async fn close_unblocks_all_classes_and_drains_buffered_jobs() {
        let q = Arc::new(LaneQueue::new(cfg(8)));
        let mut tasks = vec![];
        for class in [WorkerClass::General, WorkerClass::Reserved] {
            let q = q.clone();
            tasks.push(tokio::spawn(async move { q.dequeue_for(class).await }));
        }
        settle().await;
        q.close();
        for t in tasks {
            let r = tokio::time::timeout(Duration::from_millis(500), t)
                .await
                .unwrap()
                .unwrap();
            assert!(r.is_none());
        }

        let q = LaneQueue::new(cfg(8));
        q.enqueue(job(1, false));
        q.close();
        q.enqueue(job(2, false));
        assert_eq!(n(&q.dequeue().await.unwrap()), 1);
        assert!(q.dequeue().await.is_none());
    }

    /// Workers that time out at random while producers enqueue: every job is
    /// delivered exactly once, none are lost or duplicated.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn no_job_lost_or_duplicated_under_cancellation() {
        const JOBS: u64 = 600;
        let q = Arc::new(LaneQueue::new(cfg(3)));
        let seen = Arc::new(Mutex::new(Vec::<u64>::new()));
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));

        let mut workers = vec![];
        for w in 0..8u64 {
            let q = q.clone();
            let seen = seen.clone();
            let stop = stop.clone();
            let class = if w % 3 == 0 {
                WorkerClass::Reserved
            } else {
                WorkerClass::General
            };
            workers.push(tokio::spawn(async move {
                let mut tick = w;
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    tick = tick
                        .wrapping_mul(6364136223846793005)
                        .wrapping_add(1442695040888963407);
                    let wait = Duration::from_micros(50 + (tick >> 33) % 1500);
                    if let Ok(Some(j)) = tokio::time::timeout(wait, q.dequeue_for(class)).await {
                        seen.lock().unwrap().push(n(&j));
                        tokio::task::yield_now().await;
                    }
                }
            }));
        }

        for i in 0..JOBS {
            // Every third job is priority; reserved workers can only take those.
            q.enqueue(job(i, i % 3 == 0));
            if i % 7 == 0 {
                tokio::task::yield_now().await;
            }
        }

        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        while seen.lock().unwrap().len() < JOBS as usize {
            assert!(
                tokio::time::Instant::now() < deadline,
                "jobs lost: delivered {} of {JOBS}",
                seen.lock().unwrap().len()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        for w in workers {
            w.await.unwrap();
        }
        let mut got = seen.lock().unwrap().clone();
        got.sort_unstable();
        assert_eq!(got, (0..JOBS).collect::<Vec<_>>());
    }

    /// Workers wait without any timeout and are aborted and respawned at random
    /// while producers enqueue bursts. Nothing may be left stranded: once the
    /// system is quiet, no job may sit in a lane while a worker that could take
    /// it is parked (that is what a lost wake-up looks like).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn no_work_stranded_with_long_waits_and_random_aborts() {
        const JOBS: u64 = 1500;
        let q = Arc::new(LaneQueue::new(cfg(3)));
        let seen = Arc::new(Mutex::new(Vec::<u64>::new()));

        fn spawn_worker(
            q: &Arc<LaneQueue>,
            seen: &Arc<Mutex<Vec<u64>>>,
            class: WorkerClass,
        ) -> tokio::task::JoinHandle<()> {
            let (q, seen) = (q.clone(), seen.clone());
            tokio::spawn(async move {
                loop {
                    match q.dequeue_for(class).await {
                        Some(j) => seen.lock().unwrap().push(n(&j)),
                        None => return,
                    }
                    tokio::task::yield_now().await;
                }
            })
        }
        let classes = [
            WorkerClass::General,
            WorkerClass::General,
            WorkerClass::General,
            WorkerClass::Reserved,
            WorkerClass::Reserved,
        ];
        let workers = Arc::new(Mutex::new(
            classes
                .iter()
                .map(|c| spawn_worker(&q, &seen, *c))
                .collect::<Vec<_>>(),
        ));

        let chaos_stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let chaos = tokio::spawn({
            let (workers, chaos_stop) = (workers.clone(), chaos_stop.clone());
            let (q, seen) = (q.clone(), seen.clone());
            async move {
                let mut tick = 0x9e3779b97f4a7c15u64;
                while !chaos_stop.load(std::sync::atomic::Ordering::Relaxed) {
                    tick = tick
                        .wrapping_mul(6364136223846793005)
                        .wrapping_add(1442695040888963407);
                    let i = ((tick >> 33) % classes.len() as u64) as usize;
                    workers.lock().unwrap()[i].abort();
                    tokio::time::sleep(Duration::from_micros((tick >> 40) % 3000)).await;
                    workers.lock().unwrap()[i] = spawn_worker(&q, &seen, classes[i]);
                    tokio::time::sleep(Duration::from_micros((tick >> 20) % 200)).await;
                }
            }
        });

        for i in 0..JOBS {
            q.enqueue(job(i, i % 3 == 0));
            if i % 20 == 19 {
                tokio::time::sleep(Duration::from_micros(300)).await;
            }
        }
        chaos_stop.store(true, std::sync::atomic::Ordering::Relaxed);
        chaos.await.unwrap();

        // Quiet: wait until delivery stops, then check nothing is stranded.
        let mut last = usize::MAX;
        for _ in 0..200 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let now = seen.lock().unwrap().len();
            if now == last {
                break;
            }
            last = now;
        }
        // Aborted workers can take a job in the instant before the abort lands;
        // that job is delivered to a dead task, so only check for stranding.
        let s = q.lane_stats().unwrap();
        assert!(
            s.priority_depth == 0 || (s.general_parked == 0 && s.reserved_parked == 0),
            "priority job stranded with workers parked: {s:?}"
        );
        assert!(
            s.normal_depth == 0 || s.general_parked == 0,
            "normal job stranded with a general worker parked: {s:?}"
        );
        assert_eq!(
            (s.priority_depth, s.normal_depth),
            (0, 0),
            "jobs left queued although workers of every class are alive: {s:?}"
        );
        let mut got = seen.lock().unwrap().clone();
        let delivered = got.len();
        got.sort_unstable();
        got.dedup();
        assert_eq!(got.len(), delivered, "a job was delivered twice");
        for w in workers.lock().unwrap().iter() {
            w.abort();
        }
    }
}
