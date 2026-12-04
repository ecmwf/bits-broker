// SPDX-FileCopyrightText: 2026 European Centre for Medium-Range Weather Forecasts (ECMWF)
//
// SPDX-License-Identifier: Apache-2.0

//! Lanes-queue metrics: wait time per (pool, lane, class), lane depth, and
//! parked workers per class.
//!
//! The instruments are process-global, so this is its own test binary with one
//! test, and the meter provider is installed before anything is recorded.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bits::{Bits, Job};
use opentelemetry::global;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};
use reqwest::Client;

struct Probe {
    provider: SdkMeterProvider,
    exporter: InMemoryMetricExporter,
}

type Attrs = BTreeMap<String, String>;

impl Probe {
    fn install() -> Self {
        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone()).build();
        let provider = SdkMeterProvider::builder().with_reader(reader).build();
        global::set_meter_provider(provider.clone());
        Self { provider, exporter }
    }

    fn collect(&self, name: &str) -> Vec<(Attrs, f64)> {
        self.exporter.reset();
        self.provider.force_flush().expect("flush should succeed");
        let mut out = vec![];
        for rm in self.exporter.get_finished_metrics().unwrap() {
            for scope in rm.scope_metrics() {
                for metric in scope.metrics().filter(|m| m.name() == name) {
                    let attrs = |kvs: &mut dyn Iterator<Item = &opentelemetry::KeyValue>| {
                        kvs.map(|kv| (kv.key.to_string(), kv.value.to_string()))
                            .collect::<Attrs>()
                    };
                    match metric.data() {
                        AggregatedMetrics::U64(MetricData::Gauge(g)) => {
                            for dp in g.data_points() {
                                out.push((attrs(&mut dp.attributes()), dp.value() as f64));
                            }
                        }
                        AggregatedMetrics::F64(MetricData::Histogram(h)) => {
                            for dp in h.data_points() {
                                out.push((attrs(&mut dp.attributes()), dp.count() as f64));
                            }
                        }
                        other => panic!("unexpected data for {name}: {other:?}"),
                    }
                }
            }
        }
        out
    }

    fn value(&self, name: &str, want: &[(&str, &str)]) -> Option<f64> {
        self.collect(name)
            .into_iter()
            .find(|(attrs, _)| {
                want.iter()
                    .all(|(k, v)| attrs.get(*k).map(String::as_str) == Some(*v))
            })
            .map(|(_, v)| v)
    }

    async fn wait_for(&self, name: &str, want: &[(&str, &str)], expected: f64) {
        tokio::time::timeout(Duration::from_secs(3), async {
            while self.value(name, want) != Some(expected) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "{name} {want:?} never reached {expected}; last: {:?}",
                self.collect(name)
            )
        });
    }
}

fn job(priority: bool) -> Job {
    let mut job = Job::new(serde_json::json!({}));
    let roles = if priority { "priority" } else { "other" };
    job.user = Arc::new(
        serde_json::json!({"auth": {"realm": "ecmwf", "username": "u", "roles": [roles]}}),
    );
    job
}

#[tokio::test]
async fn lane_metrics_report_depth_parked_workers_and_wait() {
    let port = {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        l.local_addr().unwrap().port()
    };
    let config = format!(
        r#"
bits:
  site: tst
  env: dev
  worker_server:
    host: "127.0.0.1"
    port: {port}
targets:
  main:
    type: remote
    dispatcher:
      queue:
        type: lanes
        priority_roles: {{ecmwf: [priority]}}
        reserved_pools: [main_prio]
routes:
  - default:
      - target::main
"#
    );
    // Bits is built before the meter provider is installed, as in the real
    // binaries: the lane gauges must still end up on the provider.
    let bits = Bits::from_config(&config).unwrap();
    let probe = Probe::install();
    let client = Client::new();
    for _ in 0..100 {
        if client
            .get(format!("http://127.0.0.1:{port}/main/work?timeout_ms=0"))
            .send()
            .await
            .is_ok()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let pool = ("pool", "main");
    probe
        .wait_for(
            "bits.dispatcher.lane_depth",
            &[pool, ("lane", "normal")],
            0.0,
        )
        .await;

    // Queue a normal and a priority job; depths show up per lane.
    bits.submit(job(false)).expect_accepted("submit");
    let prio = bits.submit(job(true)).expect_accepted("submit");
    probe
        .wait_for(
            "bits.dispatcher.lane_depth",
            &[pool, ("lane", "normal")],
            1.0,
        )
        .await;
    probe
        .wait_for(
            "bits.dispatcher.lane_depth",
            &[pool, ("lane", "priority")],
            1.0,
        )
        .await;

    // A reserved worker takes the priority job: wait is recorded under
    // (priority, reserved) and nothing under (normal, *).
    let resp = client
        .get(format!(
            "http://127.0.0.1:{port}/main_prio/work?timeout_ms=2000"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let work: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(work["job_id"], prio.id.as_str());
    probe
        .wait_for(
            "bits.dispatcher.lane_queue_wait.seconds",
            &[pool, ("lane", "priority"), ("class", "reserved")],
            1.0,
        )
        .await;
    assert_eq!(
        probe.value(
            "bits.dispatcher.lane_queue_wait.seconds",
            &[("lane", "normal")]
        ),
        None
    );
    probe
        .wait_for(
            "bits.dispatcher.lane_depth",
            &[pool, ("lane", "priority")],
            0.0,
        )
        .await;

    // Park one general and one reserved worker on an empty priority lane...
    let general = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .get(format!("http://127.0.0.1:{port}/main/work?timeout_ms=1500"))
                .send()
                .await
                .unwrap()
                .status()
        }
    });
    // ...the general one takes the queued normal job immediately, so use the
    // reserved worker to observe parking.
    assert_eq!(general.await.unwrap(), 200);
    let reserved = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .get(format!(
                    "http://127.0.0.1:{port}/main_prio/work?timeout_ms=1500"
                ))
                .send()
                .await
                .unwrap()
                .status()
        }
    });
    probe
        .wait_for(
            "bits.dispatcher.lane_workers_parked",
            &[pool, ("class", "reserved")],
            1.0,
        )
        .await;
    assert_eq!(reserved.await.unwrap(), 204);
    probe
        .wait_for(
            "bits.dispatcher.lane_workers_parked",
            &[pool, ("class", "reserved")],
            0.0,
        )
        .await;
}
