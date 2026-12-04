// SPDX-FileCopyrightText: 2026 European Centre for Medium-Range Weather Forecasts (ECMWF)
//
// SPDX-License-Identifier: Apache-2.0

//! Reserved workers: a `lanes` queue with `reserved_pools` is served on extra
//! worker paths that share the pool's queue and job state but take only
//! priority-lane jobs.

use std::sync::Arc;
use std::time::Duration;

use bits::{Bits, Job, JobResult, PollOutcome};
use reqwest::Client;

async fn free_port() -> u16 {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    l.local_addr().unwrap().port()
}

async fn wait_for_server(port: u16) {
    let client = Client::new();
    for _ in 0..100 {
        if client
            .get(format!("http://127.0.0.1:{port}/main/work?timeout_ms=0"))
            .send()
            .await
            .is_ok()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("worker server on port {port} never became ready");
}

fn config(port: u16, advertised: bool) -> String {
    config_with(port, advertised, 100, "")
}

/// `extra` is spliced in under `dispatcher:` (indented to match).
fn config_with(port: u16, advertised: bool, streak: usize, extra: &str) -> String {
    let advertised = if advertised {
        format!("\n    advertised_addr: \"127.0.0.1:{port}\"")
    } else {
        String::new()
    };
    format!(
        r#"
bits:
  site: tst
  env: dev
  worker_server:
    host: "127.0.0.1"
    port: {port}{advertised}
targets:
  main:
    type: remote
    dispatcher:
      queue:
        type: lanes
        max_priority_streak: {streak}
        priority_roles:
          ecmwf: [priority]
        reserved_pools: [main_prio]
{extra}routes:
  - default:
      - target::main
"#
    )
}

fn make_bits(port: u16) -> Bits {
    Bits::from_config(&config(port, false)).expect("config error")
}

fn job(n: u64, priority: bool) -> Job {
    let mut job = Job::new(serde_json::json!({ "n": n }));
    let roles = if priority { "priority" } else { "other" };
    job.user = Arc::new(
        serde_json::json!({"auth": {"realm": "ecmwf", "username": "u", "roles": [roles]}}),
    );
    job
}

async fn poll(
    client: &Client,
    port: u16,
    pool: &str,
    timeout_ms: u64,
) -> Option<serde_json::Value> {
    let resp = client
        .get(format!(
            "http://127.0.0.1:{port}/{pool}/work?timeout_ms={timeout_ms}"
        ))
        .send()
        .await
        .unwrap();
    match resp.status().as_u16() {
        200 => Some(resp.json().await.unwrap()),
        204 => None,
        other => panic!("unexpected status {other} polling {pool}"),
    }
}

async fn complete(client: &Client, port: u16, pool: &str, job_id: &str) {
    let done = client
        .post(format!(
            "http://127.0.0.1:{port}/{pool}/complete/data/{job_id}"
        ))
        .header("content-type", "application/json")
        .body(r#"{"ok": true}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(done.status(), 200, "complete via /{pool}");
}

#[tokio::test]
async fn reserved_path_serves_only_priority_jobs() {
    let port = free_port().await;
    let bits = make_bits(port);
    wait_for_server(port).await;
    let client = Client::new();

    let normal = bits.submit(job(1, false)).expect_accepted("submit");
    assert!(
        poll(&client, port, "main_prio", 150).await.is_none(),
        "reserved worker must not get a normal job"
    );

    let prio = bits.submit(job(2, true)).expect_accepted("submit");
    let work = poll(&client, port, "main_prio", 2000)
        .await
        .expect("reserved worker should get the priority job");
    assert_eq!(work["request"]["n"], 2);
    assert_eq!(work["job_id"], prio.id.as_str());
    complete(&client, port, "main_prio", work["job_id"].as_str().unwrap()).await;
    assert!(matches!(
        bits.poll(&prio.id, Some(Duration::from_secs(5))).await,
        PollOutcome::Ready(JobResult::Success { .. })
    ));

    // The normal job was never touched and is served by the general path.
    let work = poll(&client, port, "main", 2000)
        .await
        .expect("general worker should get the normal job");
    assert_eq!(work["job_id"], normal.id.as_str());
    complete(&client, port, "main", normal.id.as_str()).await;
    assert!(matches!(
        bits.poll(&normal.id, Some(Duration::from_secs(5))).await,
        PollOutcome::Ready(JobResult::Success { .. })
    ));
}

#[tokio::test]
async fn general_path_takes_priority_jobs_first_when_no_reserved_worker_polls() {
    let port = free_port().await;
    let bits = make_bits(port);
    wait_for_server(port).await;
    let client = Client::new();

    bits.submit(job(1, false)).expect_accepted("submit");
    bits.submit(job(2, true)).expect_accepted("submit");

    let first = poll(&client, port, "main", 2000).await.unwrap();
    assert_eq!(first["request"]["n"], 2, "priority job first");
    let second = poll(&client, port, "main", 2000).await.unwrap();
    assert_eq!(second["request"]["n"], 1);
}

/// Job callbacks advertise the pool's own path; a reserved worker that polled
/// through its alias can finish through either path.
#[tokio::test]
async fn reserved_worker_can_heartbeat_and_complete_via_either_path() {
    let port = free_port().await;
    let bits = Bits::from_config(&config(port, true)).expect("config error");
    wait_for_server(port).await;
    let client = Client::new();

    for (n, finish_via) in [(1u64, "main_prio"), (2, "main")] {
        let handle = bits.submit(job(n, true)).expect_accepted("submit");
        let work = poll(&client, port, "main_prio", 2000).await.unwrap();
        let job_id = work["job_id"].as_str().unwrap().to_string();
        assert_eq!(
            work["callback_url"],
            format!("http://127.0.0.1:{port}/main"),
            "callback points at the pool's own path"
        );
        for pool in ["main_prio", "main"] {
            let hb = client
                .post(format!("http://127.0.0.1:{port}/{pool}/heartbeat/{job_id}"))
                .send()
                .await
                .unwrap();
            assert_eq!(hb.status(), 200, "heartbeat via /{pool}");
        }
        complete(&client, port, finish_via, &job_id).await;
        assert!(matches!(
            bits.poll(&handle.id, Some(Duration::from_secs(5))).await,
            PollOutcome::Ready(JobResult::Success { .. })
        ));
    }
}

#[tokio::test]
async fn reserved_worker_can_reject_a_job() {
    let port = free_port().await;
    let bits = make_bits(port);
    wait_for_server(port).await;
    let client = Client::new();

    let handle = bits.submit(job(1, true)).expect_accepted("submit");
    let work = poll(&client, port, "main_prio", 2000).await.unwrap();
    let job_id = work["job_id"].as_str().unwrap();
    let resp = client
        .post(format!(
            "http://127.0.0.1:{port}/main_prio/complete/reject/{job_id}"
        ))
        .header("content-type", "application/json")
        .body(r#"{"reason": "no"}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert!(!matches!(
        bits.poll(&handle.id, Some(Duration::from_secs(5))).await,
        PollOutcome::Ready(JobResult::Success { .. })
    ));
}

// ─── lanes through the broker and HTTP ───────────────────────────────────────

#[tokio::test]
async fn streak_guard_interleaves_normal_jobs_over_http() {
    let port = free_port().await;
    let bits = Bits::from_config(&config_with(port, false, 2, "")).expect("config error");
    wait_for_server(port).await;
    let client = Client::new();

    bits.submit(job(100, false)).expect_accepted("submit");
    for n in 0..4 {
        bits.submit(job(n, true)).expect_accepted("submit");
    }
    let mut order = vec![];
    for _ in 0..5 {
        let work = poll(&client, port, "main", 2000).await.unwrap();
        order.push(work["request"]["n"].as_u64().unwrap());
    }
    assert_eq!(order, vec![0, 1, 100, 2, 3]);
}

#[tokio::test]
async fn cancelled_priority_job_is_skipped_by_a_reserved_worker() {
    let port = free_port().await;
    let bits = make_bits(port);
    wait_for_server(port).await;
    let client = Client::new();

    let cancelled = bits.submit(job(1, true)).expect_accepted("submit");
    let live = bits.submit(job(2, true)).expect_accepted("submit");
    bits.cancel(&cancelled.id);
    let _ = bits.poll(&cancelled.id, Some(Duration::from_secs(5))).await;

    // The stale entry may cost one empty poll; the live job must follow.
    let mut got = None;
    for _ in 0..3 {
        if let Some(work) = poll(&client, port, "main_prio", 500).await {
            got = Some(work);
            break;
        }
    }
    let work = got.expect("reserved worker never got the live job");
    assert_eq!(work["job_id"], live.id.as_str());
    assert!(
        poll(&client, port, "main_prio", 100).await.is_none(),
        "the cancelled job must not be handed out"
    );
}

#[tokio::test]
async fn heartbeat_timeout_evicts_a_job_claimed_through_a_reserved_path() {
    let port = free_port().await;
    let extra = "      executor:\n        type: remote_pool\n        heartbeat_timeout_secs: 0.1\n";
    let bits = Bits::from_config(&config_with(port, false, 100, extra)).expect("config error");
    wait_for_server(port).await;
    let client = Client::new();

    let handle = bits.submit(job(1, true)).expect_accepted("submit");
    poll(&client, port, "main_prio", 2000).await.unwrap();
    // Never heartbeat or complete: the shared reaper must evict it.
    tokio::time::sleep(Duration::from_millis(500)).await;
    match bits.poll(&handle.id, Some(Duration::from_secs(1))).await {
        PollOutcome::Ready(JobResult::Failed { .. }) => {}
        other => panic!("expected Failed after heartbeat timeout, got {other:?}"),
    }
}

#[tokio::test]
async fn user_limit_composes_with_lanes() {
    let port = free_port().await;
    let extra = "      user_limit:\n        max: 1\n";
    let bits = Bits::from_config(&config_with(port, false, 100, extra)).expect("config error");
    wait_for_server(port).await;

    // The same priority user: the second job is over the cap whichever lane it is in.
    let first = bits.submit(job(1, true)).expect_accepted("submit");
    let second = bits.submit(job(2, true)).expect_accepted("submit");
    match bits.poll(&second.id, Some(Duration::from_secs(2))).await {
        PollOutcome::Ready(JobResult::RateLimited { .. }) => {}
        other => panic!("expected RateLimited, got {other:?}"),
    }
    assert!(
        matches!(
            bits.poll(&first.id, Some(Duration::from_millis(100))).await,
            PollOutcome::Pending { .. }
        ),
        "the first job stays queued"
    );
}

#[tokio::test]
async fn dropping_bits_releases_parked_workers_on_every_path() {
    let port = free_port().await;
    let bits = make_bits(port);
    wait_for_server(port).await;
    let client = Client::new();

    let parked: Vec<_> = ["main", "main_prio"]
        .into_iter()
        .map(|pool| {
            let client = client.clone();
            tokio::spawn(async move {
                client
                    .get(format!(
                        "http://127.0.0.1:{port}/{pool}/work?timeout_ms=30000"
                    ))
                    .send()
                    .await
                    .map(|r| r.status().as_u16())
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(300)).await;
    drop(bits);

    for p in parked {
        let outcome = tokio::time::timeout(Duration::from_secs(5), p)
            .await
            .expect("parked worker was not released by shutdown")
            .unwrap();
        // Either an empty poll or a closed connection, but never work.
        assert!(matches!(outcome, Ok(204) | Err(_)), "{outcome:?}");
    }
}

// ─── config validation ────────────────────────────────────────────────────────

fn validation_error(port: u16, targets: &str) -> String {
    let config = format!(
        r#"
bits:
  site: tst
  env: dev
  worker_server:
    host: "127.0.0.1"
    port: {port}
targets:
{targets}
routes:
  - default:
      - target::a
"#
    );
    match Bits::from_config(&config) {
        Ok(_) => panic!("config should be rejected:\n{targets}"),
        Err(e) => e.to_string(),
    }
}

const LANES: &str = "type: lanes\n        priority_roles: {ecmwf: [priority]}";

#[tokio::test]
async fn reserved_pool_name_clashing_with_a_target_is_rejected() {
    let port = free_port().await;
    let err = validation_error(
        port,
        &format!(
            "  a:\n    type: remote\n    dispatcher:\n      queue:\n        {LANES}\n        reserved_pools: [b]\n  b:\n    type: remote\n"
        ),
    );
    assert!(err.contains("already the name of a target"), "{err}");

    // Its own name is a clash too.
    let err = validation_error(
        port,
        &format!(
            "  a:\n    type: remote\n    dispatcher:\n      queue:\n        {LANES}\n        reserved_pools: [a]\n"
        ),
    );
    assert!(err.contains("already the name of a target"), "{err}");
}

#[tokio::test]
async fn reserved_pool_claimed_by_two_targets_is_rejected() {
    let port = free_port().await;
    let err = validation_error(
        port,
        &format!(
            "  a:\n    type: remote\n    dispatcher:\n      queue:\n        {LANES}\n        reserved_pools: [shared]\n  b:\n    type: remote\n    dispatcher:\n      queue:\n        {LANES}\n        reserved_pools: [shared]\n"
        ),
    );
    assert!(err.contains("also a reserved pool of target"), "{err}");
}

#[tokio::test]
async fn reserved_pools_on_a_non_remote_target_is_rejected() {
    let port = free_port().await;
    let err = validation_error(
        port,
        &format!(
            "  a:\n    type: http\n    url: \"http://localhost:1/\"\n    dispatcher:\n      queue:\n        {LANES}\n        reserved_pools: [prio]\n"
        ),
    );
    assert!(err.contains("only valid on `type: remote`"), "{err}");
}

#[tokio::test]
async fn invalid_reserved_pool_name_is_rejected() {
    let port = free_port().await;
    let err = validation_error(
        port,
        &format!(
            "  a:\n    type: remote\n    dispatcher:\n      queue:\n        {LANES}\n        reserved_pools: [\"bad/name\"]\n"
        ),
    );
    assert!(err.contains("reserved_pools"), "{err}");
}
