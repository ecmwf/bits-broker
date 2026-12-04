// SPDX-FileCopyrightText: 2026 European Centre for Medium-Range Weather Forecasts (ECMWF)
//
// SPDX-License-Identifier: Apache-2.0

mod common;

use bits::Bits;
use bits::dispatcher::{ExecutorKind, QueueKind, RemotePoolConfig};

#[test]
fn executor_kind_deserializes_async_pool() {
    let kind: ExecutorKind = serde_yaml::from_str("type: async_pool").unwrap();
    assert!(matches!(
        kind,
        ExecutorKind::AsyncPool { concurrency: None }
    ));
}

#[test]
fn executor_kind_deserializes_async_pool_with_concurrency() {
    let kind: ExecutorKind = serde_yaml::from_str("type: async_pool\nconcurrency: 4").unwrap();
    assert!(matches!(
        kind,
        ExecutorKind::AsyncPool {
            concurrency: Some(4)
        }
    ));
}

#[test]
fn executor_kind_deserializes_thread_pool_with_concurrency() {
    let kind: ExecutorKind = serde_yaml::from_str("type: thread_pool\nconcurrency: 8").unwrap();
    assert!(matches!(
        kind,
        ExecutorKind::ThreadPool {
            concurrency: Some(8)
        }
    ));
}

#[test]
fn queue_kind_deserializes_age_priority() {
    let kind: QueueKind = serde_yaml::from_str("age_priority").unwrap();
    assert!(matches!(kind, QueueKind::AgePriority));
}

#[test]
fn queue_kind_plain_strings_still_parse() {
    for (name, expected) in [
        ("fifo", QueueKind::Fifo),
        ("cost_weighted", QueueKind::CostWeighted),
        ("age_priority", QueueKind::AgePriority),
    ] {
        let kind: QueueKind = serde_yaml::from_str(name).unwrap();
        assert_eq!(kind, expected);
        // The map form with only `type` is accepted too.
        let kind: QueueKind = serde_yaml::from_str(&format!("type: {name}")).unwrap();
        assert_eq!(kind, expected);
    }
}

#[test]
fn queue_kind_lanes_parses_with_defaults() {
    let kind: QueueKind =
        serde_yaml::from_str("type: lanes\npriority_roles:\n  ecmwf: [priority, admin]").unwrap();
    let QueueKind::Lanes(cfg) = kind else {
        panic!("expected lanes");
    };
    assert_eq!(cfg.max_priority_streak, 8);
    assert_eq!(cfg.priority_roles["ecmwf"], vec!["priority", "admin"]);
}

#[test]
fn queue_kind_lanes_round_trips() {
    let kind: QueueKind = serde_yaml::from_str(
        "type: lanes\nmax_priority_streak: 3\npriority_roles:\n  ecmwf: [priority]",
    )
    .unwrap();
    let json = serde_json::to_value(&kind).unwrap();
    assert_eq!(json["type"], "lanes");
    assert_eq!(serde_json::from_value::<QueueKind>(json).unwrap(), kind);
    assert_eq!(
        serde_json::to_value(QueueKind::AgePriority).unwrap(),
        serde_json::json!("age_priority")
    );
}

#[test]
fn queue_kind_rejects_bad_input() {
    let err = |yaml: &str| {
        serde_yaml::from_str::<QueueKind>(yaml)
            .err()
            .unwrap_or_else(|| panic!("expected an error for {yaml:?}"))
            .to_string()
    };
    assert!(err("lanes").contains("needs options"), "{}", err("lanes"));
    assert!(err("bogus").contains("unknown variant"), "{}", err("bogus"));
    assert!(err("{}").contains("type"), "{}", err("{}"));
    assert!(err("type: fifo\nfoo: 1").contains("takes no options"));
    assert!(err("type: lanes").contains("priority_roles"));
    assert!(err("type: lanes\npriority_roles: {}").contains("priority_roles"));
    assert!(
        err("type: lanes\nmax_priority_streak: 0\npriority_roles: {ecmwf: [p]}")
            .contains("at least 1")
    );
    assert!(err("type: lanes\nprioriti_roles: {ecmwf: [p]}").contains("unknown field"));
    assert!(err("[fifo]").contains("queue name"));
}

#[tokio::test]
async fn lanes_queue_parses_in_a_route_config() {
    let config = r#"
bits:
  site: tst
  env: dev
  worker_server:
    host: "127.0.0.1"
    port: 0
targets:
  pool:
    type: remote
    dispatcher:
      queue:
        type: lanes
        max_priority_streak: 4
        priority_roles:
          ecmwf: [priority]
routes:
  - default:
      - target::pool
"#;
    assert!(Bits::from_config(config).is_ok());

    let bad = config.replace("[priority]", "[]");
    assert!(
        Bits::from_config(&bad).is_err(),
        "empty role list must be rejected"
    );
}

#[test]
fn remote_pool_config_defaults_apply() {
    let cfg: RemotePoolConfig = serde_yaml::from_str("{}").unwrap();
    assert_eq!(cfg.heartbeat_timeout_secs, 60.0);
}

#[test]
fn remote_pool_config_bind_field_is_rejected() {
    let result: Result<RemotePoolConfig, _> = serde_yaml::from_str("bind: \"0.0.0.0:9001\"");
    let err = result.err().unwrap().to_string();
    assert!(
        err.contains("bits.worker_server"),
        "unexpected error: {err}"
    );
}

#[test]
fn remote_pool_config_accepts_heartbeat_timeout() {
    let cfg: RemotePoolConfig = serde_yaml::from_str("heartbeat_timeout_secs: 30.5").unwrap();
    assert_eq!(cfg.heartbeat_timeout_secs, 30.5);
}

#[tokio::test]
async fn named_remote_target_without_executor_injects_default_remote_pool() {
    let config = r#"
bits:
  site: tst
  env: dev
  worker_server:
    host: "127.0.0.1"
    port: 0
targets:
  my_pool:
    type: remote
routes:
  - default:
      - target::my_pool
"#;

    let bits = Bits::from_config(config);
    assert!(
        bits.is_ok(),
        "named remote target without executor should parse successfully"
    );
}

#[tokio::test]
async fn named_remote_target_with_worker_server_parses() {
    let config = r#"
bits:
  site: tst
  env: dev
  worker_server:
    host: "127.0.0.1"
    port: 0
targets:
  mars:
    type: remote
    dispatcher:
      executor:
        type: remote_pool
routes:
  - default:
      - target::mars
"#;
    assert!(
        Bits::from_config(config).is_ok(),
        "valid config should parse"
    );
}

#[tokio::test]
async fn worker_server_accepts_advertised_addr() {
    let config = r#"
bits:
  site: tst
  env: dev
  worker_server:
    host: "127.0.0.1"
    port: 0
    advertised_addr: "10.1.2.3:9001"
targets:
  mars:
    type: remote
    dispatcher:
      executor:
        type: remote_pool
routes:
  - default:
      - target::mars
"#;
    assert!(
        Bits::from_config(config).is_ok(),
        "valid config should parse"
    );
}

#[test]
fn inline_remote_target_is_rejected() {
    let config = r#"
bits:
  site: tst
  env: dev
  worker_server:
    host: "127.0.0.1"
    port: 0
routes:
  - default:
      - target::remote: ~
"#;
    let err = Bits::from_config(config).err().unwrap().to_string();
    assert!(err.contains("named registry entry"), "unexpected: {err}");
}

#[test]
fn remote_target_without_worker_server_is_rejected() {
    let config = r#"
bits:
  site: tst
  env: dev
targets:
  mars:
    type: remote
routes:
  - default:
      - target::mars
"#;
    let err = Bits::from_config(config).err().unwrap().to_string();
    assert!(err.contains("bits.worker_server"), "unexpected: {err}");
}

#[test]
fn remote_pool_rejected_for_non_remote_target() {
    let config = r#"
bits:
  site: tst
  env: dev
routes:
  - default:
      - target::http:
          url: "http://example.com"
        dispatcher:
          executor:
            type: remote_pool
"#;

    let err = Bits::from_config(config).err().unwrap().to_string();
    assert!(
        err.contains("executor: remote_pool requires a 'remote' target action"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn remote_pool_rejects_zero_heartbeat_timeout() {
    let config = r#"
bits:
  site: tst
  env: dev
  worker_server:
    host: "127.0.0.1"
    port: 0
targets:
  pool:
    type: remote
    dispatcher:
      executor:
        type: remote_pool
        heartbeat_timeout_secs: 0
routes:
  - default:
      - target::pool
"#;
    let err = Bits::from_config(config).err().unwrap().to_string();
    assert!(
        err.contains("heartbeat_timeout_secs"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn remote_pool_rejects_negative_heartbeat_timeout() {
    let config = r#"
bits:
  site: tst
  env: dev
  worker_server:
    host: "127.0.0.1"
    port: 0
targets:
  pool:
    type: remote
    dispatcher:
      executor:
        type: remote_pool
        heartbeat_timeout_secs: -5.0
routes:
  - default:
      - target::pool
"#;
    let err = Bits::from_config(config).err().unwrap().to_string();
    assert!(
        err.contains("heartbeat_timeout_secs"),
        "unexpected error: {err}"
    );
}

#[test]
fn remote_target_rejected_with_non_remote_executor() {
    let config = r#"
bits:
  site: tst
  env: dev
  worker_server:
    host: "127.0.0.1"
    port: 0
targets:
  mars:
    type: remote
    dispatcher:
      executor:
        type: thread_pool
routes:
  - default:
      - target::mars
"#;

    let err = Bits::from_config(config).err().unwrap().to_string();
    assert!(
        err.contains("'remote' target requires executor: remote_pool"),
        "unexpected error: {err}"
    );
}

#[test]
fn concurrency_at_dispatcher_level_is_rejected() {
    let config = r#"
bits:
  site: tst
  env: dev
routes:
  - default:
      - target::http:
          url: "http://example.com"
        dispatcher:
          concurrency: 4
"#;

    let err = Bits::from_config(config).err().unwrap().to_string();
    assert!(
        err.contains("dispatcher.concurrency"),
        "unexpected error: {err}"
    );
}

#[test]
fn empty_route_is_rejected() {
    let config = r#"
bits:
  site: tst
  env: dev
routes:
  - default: []
"#;

    let err = Bits::from_config(config).err().unwrap().to_string();
    assert!(err.contains("must not be empty"), "unexpected error: {err}");
}

#[test]
fn route_must_end_in_terminal_action() {
    let _ = common::CheckDummyDelay::new(1);

    let config = r#"
bits:
  site: tst
  env: dev
routes:
  - default:
      - check::dummy_delay:
          duration_ms: 1
"#;

    let err = Bits::from_config(config).err().unwrap().to_string();
    assert!(
        err.contains("must end with a target or switch"),
        "unexpected error: {err}"
    );
}

#[test]
fn action_after_target_is_rejected() {
    let config = r#"
bits:
  site: tst
  env: dev
routes:
  - default:
      - target::http:
          url: "http://example.com"
      - target::http:
          url: "http://example.com/after"
"#;

    let err = Bits::from_config(config).err().unwrap().to_string();
    assert!(
        err.contains("unreachable action(s)"),
        "unexpected error: {err}"
    );
}

#[test]
fn action_after_switch_is_rejected() {
    let config = r#"
bits:
  site: tst
  env: dev
routes:
  - default:
      - switch:
          - nested:
              - target::http:
                  url: "http://example.com"
      - target::http:
          url: "http://example.com/after"
"#;

    let err = Bits::from_config(config).err().unwrap().to_string();
    assert!(
        err.contains("unreachable action(s)"),
        "unexpected error: {err}"
    );
}

#[test]
fn nested_switch_routes_are_validated_recursively() {
    let _ = common::CheckDummyDelay::new(1);

    let config = r#"
bits:
  site: tst
  env: dev
routes:
  - default:
      - switch:
          - nested:
              - check::dummy_delay:
                  duration_ms: 1
"#;

    let err = Bits::from_config(config).err().unwrap().to_string();
    assert!(
        err.contains("must end with a target or switch"),
        "unexpected error: {err}"
    );
}

#[test]
fn completely_invalid_yaml_is_rejected() {
    assert!(Bits::from_config("{{{{not yaml at all").is_err());
}

#[test]
fn non_mapping_yaml_is_rejected() {
    assert!(Bits::from_config("just a plain string").is_err());
}

#[test]
fn missing_routes_section_is_rejected() {
    let config = r#"
bits:
  site: tst
  env: dev
  sweep_interval_secs: 0.1
"#;
    let bits = Bits::from_config(config);
    assert!(
        bits.is_ok(),
        "missing routes section should now be accepted: {:?}",
        bits.err()
    );
}

#[test]
fn unknown_action_namespace_is_rejected() {
    let config = r#"
bits:
  site: tst
  env: dev
routes:
  - default:
      - banana::something: ~
"#;
    let err = Bits::from_config(config).err().unwrap().to_string();
    assert!(
        err.to_lowercase().contains("unknown"),
        "expected unknown namespace error, got: {err}"
    );
}

#[test]
fn unknown_action_name_is_rejected() {
    let config = r#"
bits:
  site: tst
  env: dev
routes:
  - default:
      - target::this_target_does_not_exist: ~
"#;
    let err = Bits::from_config(config).err().unwrap().to_string();
    assert!(
        err.to_lowercase().contains("unknown"),
        "expected unknown action error, got: {err}"
    );
}

#[test]
fn routes_must_be_array() {
    let config = r#"
bits:
  site: tst
  env: dev
routes:
  default:
    - target::http:
        url: "http://example.com"
"#;
    let err = Bits::from_config(config).err().unwrap().to_string();
    assert!(err.contains("array"), "expected array error, got: {err}");
}

#[test]
fn legacy_bits_tikv_key_is_rejected() {
    let config = r#"
bits:
  site: tst
  env: dev
  tikv:
    endpoints:
      - 127.0.0.1:2379
routes:
  - default: []
"#;
    let err = Bits::from_config(config).err().unwrap().to_string();
    assert!(
        err.contains("unknown field"),
        "legacy bits.tikv should be rejected, got: {err}"
    );
}

#[test]
fn legacy_bits_nats_key_is_rejected() {
    let config = r#"
bits:
  site: tst
  env: dev
  nats:
    url: "nats://localhost:4222"
routes:
  - default: []
"#;
    let err = Bits::from_config(config).err().unwrap().to_string();
    assert!(
        err.contains("unknown field"),
        "legacy bits.nats should be rejected, got: {err}"
    );
}

#[test]
fn persistence_missing_type_is_rejected() {
    let config = r#"
bits:
  site: tst
  env: dev
  persistence:
    url: "nats://localhost:4222"
routes:
  - default: []
"#;
    let err = Bits::from_config(config).err().unwrap().to_string();
    assert!(
        err.contains("missing field") || err.contains("type"),
        "missing type should be rejected, got: {err}"
    );
}

#[test]
fn persistence_invalid_type_is_rejected() {
    let config = r#"
bits:
  site: tst
  env: dev
  persistence:
    type: redis
routes:
  - default: []
"#;
    let err = Bits::from_config(config).err().unwrap().to_string();
    assert!(
        err.contains("unknown variant"),
        "invalid type should be rejected, got: {err}"
    );
}
