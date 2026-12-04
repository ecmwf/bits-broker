// SPDX-FileCopyrightText: 2026 European Centre for Medium-Range Weather Forecasts (ECMWF)
//
// SPDX-License-Identifier: Apache-2.0

mod common;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::BoxFuture;

use bits::actions::{ActionError, CheckResult};
use bits::dispatcher::{DispatchGuard, Dispatcher, ExecutorKind, LanesConfig, QueueKind};
use bits::job::Job;

fn lanes(streak: usize) -> QueueKind {
    QueueKind::Lanes(LanesConfig {
        max_priority_streak: streak,
        priority_roles: BTreeMap::from([("ecmwf".to_string(), vec!["priority".to_string()])]),
        reserved_pools: vec![],
    })
}

fn flags(spec: &[(u32, bool)]) -> Vec<(u32, Job)> {
    spec.iter().map(|&(id, p)| (id, job(p))).collect()
}

fn job(priority: bool) -> Job {
    let mut job = Job::new(serde_json::json!({}));
    let roles = if priority {
        serde_json::json!(["priority"])
    } else {
        serde_json::json!(["other"])
    };
    job.user =
        Arc::new(serde_json::json!({"auth": {"realm": "ecmwf", "username": "u", "roles": roles}}));
    job
}

/// Runs a blocker on a single-slot pool, queues the jobs behind it, releases
/// the blocker and returns the order in which the queued jobs ran.
async fn run_order(kind: QueueKind, queued: Vec<(u32, Job)>) -> Vec<u32> {
    let dispatcher = Arc::new(
        Dispatcher::<CheckResult>::from_config(
            Some(&kind),
            Some(&ExecutorKind::AsyncPool {
                concurrency: Some(1),
            }),
            None,
            None,
            bits::dispatcher::DEFAULT_QUEUE_CAPACITY,
        )
        .expect("dispatcher config should not error")
        .expect("dispatcher should be created"),
    );
    let order = Arc::new(Mutex::new(Vec::new()));

    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let blocker_work: BoxFuture<'static, Result<CheckResult, ActionError>> = Box::pin(async move {
        let _ = release_rx.await;
        Ok(CheckResult::Pass)
    });
    let blocker = tokio::spawn(dispatcher.dispatch(&job(false), DispatchGuard::None, blocker_work));
    // The blocker must hold the only slot before anything else is queued.
    tokio::time::sleep(Duration::from_millis(20)).await;

    let mut handles = vec![];
    for (id, queued_job) in queued {
        let order = Arc::clone(&order);
        let work: BoxFuture<'static, Result<CheckResult, ActionError>> = Box::pin(async move {
            order.lock().unwrap().push(id);
            Ok(CheckResult::Pass)
        });
        handles.push(tokio::spawn(dispatcher.dispatch(
            &queued_job,
            DispatchGuard::None,
            work,
        )));
        // Preserve enqueue order across the spawned tasks.
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let _ = release_tx.send(());
    blocker.await.unwrap().unwrap();
    for h in handles {
        h.await.unwrap().unwrap();
    }
    order.lock().unwrap().clone()
}

#[tokio::test]
async fn priority_jobs_run_before_normal_jobs_that_arrived_earlier() {
    let order = run_order(
        lanes(100),
        flags(&[(1, false), (2, false), (3, true), (4, false), (5, true)]),
    )
    .await;
    assert_eq!(order, vec![3, 5, 1, 2, 4]);
}

#[tokio::test]
async fn streak_guard_interleaves_normal_jobs_under_a_priority_flood() {
    let order = run_order(
        lanes(2),
        flags(&[(1, false), (10, true), (11, true), (12, true), (13, true)]),
    )
    .await;
    assert_eq!(order, vec![10, 11, 1, 12, 13]);
}

#[tokio::test]
async fn jobs_without_a_matching_role_are_normal() {
    let with_user = |user: serde_json::Value| {
        let mut j = Job::new(serde_json::json!({}));
        j.user = Arc::new(user);
        j
    };
    let order = run_order(
        lanes(100),
        vec![
            // Anonymous, wrong realm, and no roles: all normal, FIFO among themselves.
            (1, with_user(serde_json::json!({}))),
            (
                2,
                with_user(
                    serde_json::json!({"auth": {"realm": "cds", "username": "u", "roles": ["priority"]}}),
                ),
            ),
            (
                3,
                with_user(serde_json::json!({"auth": {"realm": "ecmwf", "username": "u"}})),
            ),
            (4, job(true)),
        ],
    )
    .await;
    assert_eq!(order, vec![4, 1, 2, 3]);
}
