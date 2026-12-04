// SPDX-FileCopyrightText: 2026 European Centre for Medium-Range Weather Forecasts (ECMWF)
//
// SPDX-License-Identifier: Apache-2.0

pub mod age_priority;
pub mod cost_weighted;
pub mod fifo;
pub mod lanes;

pub use age_priority::AgePriorityQueue;
pub use cost_weighted::CostWeightedQueue;
pub use fifo::FifoQueue;
pub use lanes::{LaneQueue, LaneStats, LanesConfig};

use async_trait::async_trait;

use crate::job::Job;

/// Selects the queue implementation to construct from config.
///
/// In YAML/JSON the simple kinds are plain strings (`fifo`, `cost_weighted`,
/// `age_priority`); `lanes` takes options and is written as a map with
/// `type: lanes` (see [`LanesConfig`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueueKind {
    Fifo,
    CostWeighted,
    AgePriority,
    Lanes(LanesConfig),
}

const QUEUE_KIND_NAMES: &[&str] = &["fifo", "cost_weighted", "age_priority", "lanes"];

impl serde::Serialize for QueueKind {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::Error;
        match self {
            QueueKind::Fifo => serializer.serialize_str("fifo"),
            QueueKind::CostWeighted => serializer.serialize_str("cost_weighted"),
            QueueKind::AgePriority => serializer.serialize_str("age_priority"),
            QueueKind::Lanes(cfg) => {
                let mut value = serde_json::to_value(cfg).map_err(S::Error::custom)?;
                if let Some(map) = value.as_object_mut() {
                    map.insert("type".into(), "lanes".into());
                }
                serde::Serialize::serialize(&value, serializer)
            }
        }
    }
}

impl<'de> serde::Deserialize<'de> for QueueKind {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        use serde_json::Value;

        fn simple<E: Error>(name: &str) -> Result<QueueKind, E> {
            match name {
                "fifo" => Ok(QueueKind::Fifo),
                "cost_weighted" => Ok(QueueKind::CostWeighted),
                "age_priority" => Ok(QueueKind::AgePriority),
                "lanes" => Err(E::custom(
                    "queue `lanes` needs options: write it as a map with `type: lanes` and `priority_roles`",
                )),
                other => Err(E::unknown_variant(other, QUEUE_KIND_NAMES)),
            }
        }

        match Value::deserialize(deserializer)? {
            Value::String(name) => simple(&name),
            Value::Object(mut map) => {
                let ty = match map.remove("type") {
                    Some(Value::String(ty)) => ty,
                    Some(_) => return Err(D::Error::custom("queue `type` must be a string")),
                    None => return Err(D::Error::missing_field("type")),
                };
                if ty == "lanes" {
                    let cfg =
                        LanesConfig::deserialize(Value::Object(map)).map_err(D::Error::custom)?;
                    cfg.validate().map_err(D::Error::custom)?;
                    Ok(QueueKind::Lanes(cfg))
                } else {
                    let kind = simple(&ty)?;
                    match map.keys().next() {
                        Some(key) => Err(D::Error::custom(format!(
                            "queue `{ty}` takes no options (got `{key}`)"
                        ))),
                        None => Ok(kind),
                    }
                }
            }
            other => Err(D::Error::invalid_type(
                serde::de::Unexpected::Other(match other {
                    Value::Null => "null",
                    Value::Bool(_) => "a boolean",
                    Value::Number(_) => "a number",
                    _ => "a sequence",
                }),
                &"a queue name or a map with `type`",
            )),
        }
    }
}

/// Which kind of worker is asking a queue for a job. Only [`LaneQueue`] treats
/// the classes differently; every other queue serves both the same way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerClass {
    /// Takes any job (priority lane first, for queues with lanes).
    General,
    /// Takes only priority-lane jobs.
    Reserved,
}

impl WorkerClass {
    pub fn as_str(self) -> &'static str {
        match self {
            WorkerClass::General => "general",
            WorkerClass::Reserved => "reserved",
        }
    }
}

/// A queue is a pure data structure: items go in via `enqueue` and come out
/// via `dequeue` in an implementation-defined order (FIFO, priority, etc.).
///
/// Weighted implementations spawn internal threads to maintain their storage
/// ordering. Those threads never pop items — only `dequeue` does that.
///
/// Calling `close` requests that the queue shut down: future `enqueue`
/// calls are silently dropped, and `dequeue` will eventually return
/// `None`. Implementations may drain or drop already-buffered items;
/// callers must not rely on all enqueued items being dequeued.
#[async_trait]
pub trait Queue: Send + Sync {
    fn enqueue(&self, job: Job);
    async fn dequeue(&self) -> Option<Job>;

    /// Like [`dequeue`](Queue::dequeue), for a worker of the given class.
    /// The default ignores the class.
    async fn dequeue_for(&self, _class: WorkerClass) -> Option<Job> {
        self.dequeue().await
    }

    /// The lane a job is (or would be) queued in, for queues with lanes.
    fn lane_of(&self, _job: &Job) -> Option<&'static str> {
        None
    }

    /// Lane depths and parked-worker counts, for queues with lanes.
    fn lane_stats(&self) -> Option<LaneStats> {
        None
    }

    /// Shut the queue down. Future `enqueue` calls are dropped.
    /// Already-buffered items may be drained or dropped depending on
    /// the implementation. The default implementation is a no-op.
    fn close(&self) {}
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn fifo_queue_basic_usage() {
        let q = FifoQueue::new();

        q.enqueue(Job::new(serde_json::json!({"n": 1})));
        q.enqueue(Job::new(serde_json::json!({"n": 2})));

        let first = q.dequeue().await.unwrap();
        let second = q.dequeue().await.unwrap();

        assert_eq!(first.request["n"], 1);
        assert_eq!(second.request["n"], 2);
    }

    #[tokio::test]
    async fn cost_weighted_queue_basic_usage() {
        let q = CostWeightedQueue::new();

        let mut cheap = Job::new(serde_json::json!({}));
        cheap.metadata_mut()["cost"] = serde_json::json!(1u64);
        let mut expensive = Job::new(serde_json::json!({}));
        expensive.metadata_mut()["cost"] = serde_json::json!(99u64);

        q.enqueue(expensive);
        q.enqueue(cheap);

        // Give the worker time to ingest both before dequeuing.
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;

        let first = q.dequeue().await.unwrap();
        assert_eq!(
            first.metadata["cost"].as_u64().unwrap(),
            1,
            "cheaper job should come out first"
        );
    }

    #[tokio::test]
    async fn age_priority_queue_eventually_promotes_old_expensive_job() {
        let q = AgePriorityQueue::new();

        let mut expensive = Job::new(serde_json::json!({}));
        expensive.metadata_mut()["cost"] = serde_json::json!(100u64);
        q.enqueue(expensive);

        tokio::time::sleep(std::time::Duration::from_millis(150)).await;

        let mut cheap = Job::new(serde_json::json!({}));
        cheap.metadata_mut()["cost"] = serde_json::json!(1u64);
        q.enqueue(cheap);

        tokio::time::sleep(std::time::Duration::from_millis(5)).await;

        let first = q.dequeue().await.unwrap();
        assert_eq!(
            first.metadata["cost"].as_u64().unwrap(),
            100,
            "older expensive job should eventually outrank a newly-arrived cheap job"
        );
    }

    #[tokio::test]
    async fn fifo_close_returns_none_on_empty() {
        let q = FifoQueue::new();
        q.close();
        assert!(q.dequeue().await.is_none());
    }

    #[tokio::test]
    async fn fifo_close_drains_buffered_then_none() {
        let q = FifoQueue::new();
        q.enqueue(Job::new(serde_json::json!({"n": 1})));
        q.close();
        assert!(q.dequeue().await.is_some(), "buffered item should drain");
        assert!(
            q.dequeue().await.is_none(),
            "should return None after drain"
        );
    }

    #[tokio::test]
    async fn fifo_enqueue_after_close_is_dropped() {
        let q = FifoQueue::new();
        q.close();
        q.enqueue(Job::new(serde_json::json!({})));
        assert!(q.dequeue().await.is_none());
    }

    #[tokio::test]
    async fn cost_weighted_close_returns_none() {
        let q = CostWeightedQueue::new();
        q.close();
        assert!(q.dequeue().await.is_none());
    }

    #[tokio::test]
    async fn age_priority_close_returns_none() {
        let q = AgePriorityQueue::new();
        q.close();
        assert!(q.dequeue().await.is_none());
    }

    #[tokio::test]
    async fn fifo_close_unblocks_waiting_dequeue() {
        let q = std::sync::Arc::new(FifoQueue::new());
        let q2 = std::sync::Arc::clone(&q);
        let handle = tokio::spawn(async move { q2.dequeue().await });
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        q.close();
        let result = tokio::time::timeout(std::time::Duration::from_secs(1), handle)
            .await
            .expect("should not timeout")
            .expect("task should not panic");
        assert!(result.is_none());
    }
}
