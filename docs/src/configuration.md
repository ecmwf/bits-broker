<!--
SPDX-FileCopyrightText: 2026 European Centre for Medium-Range Weather Forecasts (ECMWF)

SPDX-License-Identifier: Apache-2.0
-->

# Configuration

BITS configuration is a single YAML file with typed registries
(`checks`, `transforms`, `targets`) and an optional `routes` section.

Routes can be defined statically in the YAML or added programmatically at runtime via
`Bits::add_route()`. This is useful when the host application manages its own collection
or tenant model and maps each to a separate BITS route. See
[Programmatic Routes](#programmatic-routes) below.

## Registries

Registries hold **named, reusable action definitions**. Each entry has a `type:` key that
identifies the action, plus any action-specific fields.

```yaml
checks:
  is_privileged:
    type: match
    class: od

transforms:
  expand:
    type: metkit_expansion
    expand_parameters: true

targets:
  backend:
    type: http
    url: "http://my-service/api"
```

Named registry entries are referenced in routes using the `check::`, `transform::`, and
`target::` prefixes. This makes the type of each step visible in the route and ensures shared
resources (such as a target with a dispatcher) are the same instance in memory.

> The examples in this page use domain-specific actions (`match`,
> `metkit_expansion`, `has_role`, `schedule_released`, etc.) that would be
> registered by the host application. The core `bits` library ships only
> `target::http` and `target::remote`. See [Custom Actions](custom-actions.md).

## Routes

The `routes` section is **optional**. When present, it defines ordered pipelines of action steps
that are loaded at config parse time. Steps reference named registry entries or define actions
inline. When omitted, routes must be added programmatically via `add_route()`. See
[Programmatic Routes](#programmatic-routes).

```yaml
routes:
  - default:
      - transform::expand          # reference a named registry entry
      - switch:
          - privileged:
              - check::is_privileged
              - target::backend
          - public:
              - check::match:      # inline action - no registry entry needed
                  class: ea
              - target::backend
```

A `switch` tries its named routes in order and returns the result of the first route whose checks
all pass. Routes may be nested.

### Inline actions

Actions can be defined directly in a route without a registry entry:

```yaml
- check::match:
    class: od
```

Inline actions are not reusable. Each occurrence is an independent instance. Use the registry
when you want to share an action (and its dispatcher) across multiple routes.

### Role-based access control

`has_role` checks that the authenticated user belongs to a listed realm and holds at least one of
the allowed roles for that realm. The `roles` field is a map of realm name to allowed role lists:

```yaml
- check::has_role:
    roles:
      ecmwf:
        - admin
        - data_access
      cds:
        - viewer
```

A user passes if their realm appears in the map **and** they hold any of the roles listed under
that realm. Users whose realm is not listed, or who lack a matching role, are rejected.

Rejections use a generic `"insufficient permissions"` message to avoid leaking realm/role details.
Two distinct `WARN`-level log messages help operators diagnose failures:

- `"user realm not listed in allowed realms"`: the user's realm doesn't appear in the `roles` map.
- `"realm matched but user lacks a required role"`: the realm matched but the user holds none of the
  allowed roles.

## Dispatcher

Any action step (check, transform, or target) can include a `dispatcher:` section to control
queuing and concurrency.

For **named registry entries**, `dispatcher:` is nested inside the entry alongside `type:`:

```yaml
targets:
  backend:
    type: http
    url: "http://my-service/api"
    dispatcher:
      queue: cost_weighted
      executor:
        type: async_pool
        concurrency: 8
```

For **inline steps**, `dispatcher:` is a sibling key in the action mapping:

```yaml
routes:
  - default:
      - target::http:
          url: "http://my-service/api"
        dispatcher:
          queue: cost_weighted
          executor:
            type: async_pool
            concurrency: 8
```

### Dispatcher fields

| Field | Values | Default |
|-------|--------|---------|
| `queue` | `fifo`, `cost_weighted`, `age_priority`, or a `lanes` map | `fifo` |
| `executor.type` | `async_pool`, `thread_pool`, `remote_pool` | `async_pool` |
| `executor.concurrency` | positive integer | 256 |

- `executor.concurrency` applies to `async_pool` and `thread_pool` only.
  `remote_pool` does not accept a concurrency setting; parallelism is
  determined by how many workers are polling.
- `cost_weighted` ordering requires a `metadata["cost"]` value set by a prior transform.
- `age_priority` ages waiting jobs into service while still making larger-cost jobs wait longer to gain queue priority.
- `lanes` is a two-lane queue (priority and normal); see [Priority lanes](#priority-lanes).
- `thread_pool` offloads work to dedicated OS threads. Use this for CPU-bound or blocking work.
- `remote_pool` is only valid with `target::remote` and is auto-inserted when using that target
  type. Any other combination is rejected at config parse time.
- For the remote worker HTTP API and worker lifecycle, see
  [External Workers](external-workers.md).

### Priority lanes

`queue: {type: lanes}` keeps two FIFO lanes, priority and normal, and picks the lane
from the submitting user's roles:

```yaml
targets:
  backend:
    type: http
    url: "http://my-service/api"
    dispatcher:
      queue:
        type: lanes
        max_priority_streak: 8        # optional, default 8, must be >= 1
        priority_roles:               # realm -> roles
          ecmwf: [priority, admin]
```

Fields of `queue` when `type: lanes`:

| Field | Required | Default | Meaning |
|---|---|---|---|
| `type` | yes | | `lanes` |
| `priority_roles` | yes | | map of realm to a non-empty list of roles; a user holding any listed role of their own realm is a priority user |
| `max_priority_streak` | no | `8` | workers take at most this many priority jobs in a row while a normal job waits (at least 1) |
| `reserved_pools` | no | none | alias worker paths whose workers take only priority jobs; `type: remote` targets only, see [Reserved workers](external-workers.md#9-reserved-workers) |

- A job is a priority job when its user's `auth.realm` is listed and `auth.roles`
  contains any of that realm's listed roles. Roles of another realm never count.
  Everything else, including anonymous users, goes to the normal lane. At least one
  realm with at least one role is required.
- Workers take priority jobs first. To keep a steady stream of priority jobs from
  starving normal ones, after `max_priority_streak` priority jobs in a row (counted across all
  the workers polling the queue on that broker) a worker takes one normal job if any is
  waiting. Order within a lane is FIFO.
- On its own the lane only changes the order in which queued jobs are picked up. It does
  not reserve capacity: when every worker is busy, a priority job still waits for one to
  finish. On `type: remote` targets, the optional `reserved_pools: [name, ...]` setting adds
  reserved workers that do reserve capacity; see [Reserved workers](external-workers.md#9-reserved-workers).
- The queue is per broker, like every queue: ordering is between the jobs queued on
  the same broker.
- `queue_capacity` and per-user limits apply to both lanes together.

### Per-user limits

A dispatcher can enforce a hard **per-user admission cap** — the number of jobs a
single user may have *queued or in-flight* on that dispatcher at once. When a
user is already at their ceiling, further dispatches are rejected (rather than
queued) with a `UserLimitExceeded` error. Accounting is always per
`(dispatcher, realm, username)`; it is never a global tally across dispatchers.

The user identity is `(realm, username)`, read from `job.user.auth`. The
ceiling **value** is derived from the job's identity — its realm and its
**realm-scoped roles** (`job.user.auth.roles`):

```yaml
dispatcher:
  queue: cost_weighted
  executor:
    type: async_pool
    concurrency: 8
  user_limit:
    max: 4                  # global default when the user's realm has no block
    realms:
      ecmwf:
        max: 20             # realm default (ecmwf users with no matching role)
        roles:
          premium: 100      # ceiling for role 'premium' *within realm ecmwf*
          admin: 1000
      other-realm:
        max: 8              # realm default, no role-specific ceilings
```

- `max` (top level, optional) — global default ceiling, used when the user's
  realm has no block.
- `realms.<realm>.max` (optional) — realm-level default for that realm.
- `realms.<realm>.roles.<role>` (optional) — ceiling for that role **within that
  realm only**, matched against entries of the user's `auth.roles` array.
- A bare `user_limit: { max: N }` keeps its simple meaning: a single global cap.
- A resolved ceiling of `0` is valid and means **deny all jobs** for that user.
  Combined with most-generous-wins, this expresses "deny by default, allow
  certain roles": e.g. `max: 0` at the top with `roles: { admin: 100 }` under a
  realm denies everyone except that realm's `admin`s (role ceilings never lower a cap).

**Precedence — most generous applicable limit wins.** For a job in realm `R`
with roles `{r1, r2, …}`, the effective ceiling is the **maximum** over the
applicable candidates: the global `max`, `realms[R].max`, and
`realms[R].roles[ri]` for each matching role. Granting a user a privileged
realm-scoped role can therefore only raise their cap, never lower it. Role
matching is confined to the user's own realm block — a `premium` role under
realm `ecmwf` never applies to a user in another realm, even one that also has a
role literally named `premium`.

**Fail-open.** When no ceiling applies, the user is **not limited**:

- An unidentifiable user (missing/non-string `realm` or `username`) is never
  limited (anonymous requests always pass).
- An identifiable user whose realm has no block and where no global `max` is set
  is not limited.
- A role-only realm block leaves users with no matching role uncapped.

Every ceiling must be a non-negative integer (`0` = deny-all; see above).
Unknown keys inside `user_limit` (or a realm block) are rejected — a typo such as
`realm:` or `role:` would otherwise be silently ignored and, because resolution
fails open, leave users unintentionally uncapped. A `user_limit` block that
defines no ceiling at all (empty block, or a realm block with neither `max` nor a
non-empty `roles`) is rejected at config parse time. Omitting `user_limit`
entirely is valid and leaves the dispatcher unlimited.

## Silent rejections

When all routes in a switch reject a job, the error returned to the user includes rejection
reasons from actions that are **not silent**. Route-selection checks (like `match`) are silent by
default, so their rejections are internal routing decisions. Validation checks (like
`schedule_released`) are not silent, so their rejections should reach the user.

Each action sets its own default. You can override per-step with the `silent` key:

For **named registry entries**:

```yaml
checks:
  schedule:
    type: schedule_released
    path: /etc/schedule.xml
    silent: true               # override: suppress this check's rejections
```

For **inline steps**:

```yaml
routes:
  - default:
      - check::match:
            class: od
        silent: false          # override: surface this match check's rejections
      - target::backend
```

## Top-level bits settings

The optional `bits:` section configures broker identity and persistence policy:

```yaml
bits:
  persist_after_secs: 10.0   # persist jobs still in-flight after this many seconds
```

| Field | Purpose |
|-------|---------|
| `persist_after_secs` | Threshold before a job is written to durable storage. Jobs completing before this threshold are never persisted. |

Persistence requires a storage backend configured under `bits.persistence`.
Two backends are supported:

- **NATS JetStream KV** (`type: nats`): build with `--features nats`
- **TiKV** (`type: tikv`): build with `--features tikv`

If a persistence backend is configured but the crate is built without the
matching feature, startup fails immediately with a `CONFIG_FEATURE_DISABLED`
error. See [Deployment](deployment.md) for backend setup details.

## Programmatic Routes

When the host application manages its own routing model (e.g. per-collection or per-tenant
routing), routes can be added after config load via `Bits::add_route()`.

The YAML file still defines registries (`checks`, `targets`, `transforms`), `bits:` settings, and
optionally a `worker_server:` block, but the `routes` section can be omitted entirely.

### add_route

`Bits::add_route()` parses a route YAML fragment against the already-loaded registries and
returns a `RouteHandle`:

```rust
let bits = Bits::from_config(config)?;

// Parse a route from a YAML value. Actions that reference named
// registry entries (e.g. target::backend) share the same Arc instances.
let handle: RouteHandle = bits.add_route("my_collection", &route_yaml_value)?;

// Submit a job via the named route handle
let job_handle = handle.submit(Job::new(json!({"class": "od"})));
```

### RouteHandle

`add_route()` returns a `RouteHandle`, an opaque handle the host application uses to submit
jobs to a specific route. The host keeps the mapping from its own collection/tenant names to
route handles.

### Shared resources

Routes added via `add_route()` share the same action registries and target `Arc`s as routes
defined in the YAML. This means a named target like `target::backend` with a dispatcher is the
same instance across all routes, so jobs from any route contend on the same concurrency pool and
queue.

### Worker server

When using `target::remote` with programmatic routes, remote pool targets may be registered
during `add_route()`, after the initial config parse. The worker server is started
automatically inside `add_route()` whenever remote pools have been registered. The call is
idempotent. Once the listener is bound, subsequent `add_route()` calls skip re-binding.

No explicit worker server management is needed from the host application.
