<!--
SPDX-FileCopyrightText: 2026 European Centre for Medium-Range Weather Forecasts (ECMWF)

SPDX-License-Identifier: Apache-2.0
-->

# External Workers

BITS can hand jobs to custom remote workers with `target::remote` and
`executor: remote_pool`.

This mode is useful when:

- worker code lives outside the broker process,
- workers need their own runtime, dependencies, or hardware,
- you want pull-based execution (workers fetch work when ready).

## 1) Configure a remote target

You can define a named target:

```yaml
bits:
  worker_server:
    host: "0.0.0.0"
    port: 9001

targets:
  worker_pool:
    type: remote
    dispatcher:
      queue: cost_weighted
      executor:
        type: remote_pool
        heartbeat_timeout_secs: 60

routes:
  - default:
      - target::worker_pool
```

Important rules:

- Remote targets must be defined as named entries in the `targets:` registry
  (not inline). The registry entry name becomes the pool name in the worker
  API path (e.g. `targets.mars` exposes `/mars/work`).
- `type: remote` automatically uses the `remote_pool` executor. If you omit
  the `dispatcher.executor` block, BITS injects a default remote pool config
  (`heartbeat_timeout_secs: 60`).
- The worker server bind address is configured at `bits.worker_server`, not
  inside the executor. All remote pools share a single HTTP server.

## 2) Worker API contract

When `remote_pool` is configured, BITS starts an HTTP server with dedicated work, heartbeat,
and terminal outcome endpoints.

All endpoints are namespaced under `/{pool_name}/`, where `pool_name` is the
target's registry entry name (e.g., `mars`):

| Endpoint | Method | Purpose | Success codes |
|---|---|---|---|
| `/{pool}/work?timeout_ms=N` | `GET` | Long-poll for one available job | `200`, `204` |
| `/{pool}/heartbeat/{job_id}` | `POST` | Keep an in-progress job alive | `200`, `404` |
| `/{pool}/complete/data/{job_id}` | `POST` | Stream successful response body | `200`, `404` |
| `/{pool}/complete/reject/{job_id}` | `POST` | Submit business rejection JSON | `200`, `404` |
| `/{pool}/complete/error/{job_id}` | `POST` | Submit worker failure JSON | `200`, `404` |
| `/{pool}/complete/redirect/{job_id}` | `POST` | Submit redirect JSON | `200`, `404` |

### `GET /{pool}/work?timeout_ms=N`

- Blocks until a job is available or timeout expires.
- Returns `200 OK` with JSON when a job is assigned.
- Returns `204 No Content` on timeout (no work available).

Response body:

```json
{
  "job_id": "0217scypcc00000000000000",
  "request": {"dataset": "era5"},
  "user": {"id": "alice"},
  "metadata": {"cost": 2.0}
}
```

Notes:

- `job_id` is an opaque request ID; workers must pass it back unchanged in heartbeat and completion calls.
- `request` is the transformed request as it reached the remote target step.
- `metadata` includes values produced by earlier transforms.
- One poll returns at most one job.

### `POST /{pool}/heartbeat/{job_id}`

Send heartbeats while processing a job.

- `200 OK`: heartbeat accepted.
- `404 Not Found`: job is no longer in progress (already completed, evicted, or unknown).

If no heartbeat arrives within `heartbeat_timeout_secs`, BITS evicts the in-progress job and
the broker side returns a failed result.

### `POST /{pool}/complete/data/{job_id}`

Submit exactly one successful terminal outcome for a claimed job.

- The HTTP request body is the result stream.
- `Content-Type` is forwarded to the final client response.
- `Content-Length` is forwarded when provided, otherwise the client receives a chunked stream.

Example:

```http
POST /complete/data/0217scypcc00000000000000 HTTP/1.1
Content-Type: application/x-grib

...streamed bytes...
```

### `POST /{pool}/complete/reject/{job_id}`

```json
{
  "reason": "unsupported request"
}
```

### `POST /{pool}/complete/redirect/{job_id}`

```json
{
  "location": "https://my-bucket.s3.amazonaws.com/path/object.grib?X-Amz-Signature=...",
  "message": "Download is ready"
}
```

`message` is optional for redirect.

### `POST /{pool}/complete/error/{job_id}`

```json
{
  "message": "worker internal failure"
}
```

Response codes:

- `200 OK`: completion accepted.
- `404 Not Found`: job is not in progress (unknown, already completed, or heartbeat timed out).

## 3) End-to-end flow

1. Client submits job to BITS.
2. Route reaches `target::remote`.
3. BITS queues the job in the remote pool.
4. A worker long-polls `/work` and receives job payload.
5. Worker processes job and sends periodic `/heartbeat/{job_id}`.
6. Worker posts final outcome to one of the `/complete/.../{job_id}` endpoints.
7. BITS unblocks the waiting route and returns result to the client.

## 4) Outcome mapping inside BITS

| Worker outcome | Internal action result | Client-visible effect |
|---|---|---|
| `complete/data` | `TargetResult::Complete(JobResult::Success)` | Success response streamed end-to-end with worker `Content-Type` |
| `redirect` | `TargetResult::Complete(JobResult::Redirect)` | Redirect response (for HTTP frontends typically `303 See Other` with `Location`) |
| `reject` | `TargetResult::Reject` | Current route is rejected; switch tries next route. If none match, client gets an error |
| `error` | `ActionError::ResourceError` | Job becomes `Failed` |
| Heartbeat timeout / worker disconnect | `ActionError::ResourceError` | Job becomes `Failed` |

## 5) Worker implementation checklist

- Long-poll `/work` continuously (with jittered retry on transport errors).
- Start heartbeating immediately after receiving a job.
- Stop heartbeating once a `/complete/.../{job_id}` endpoint returns `200` or `404`.
- Treat `404` from heartbeat or complete as terminal for that job.
- Distinguish business rejection (`status: reject`) from execution failure (`status: error`).
- Use `status: redirect` when data should be fetched from object storage rather than streamed
  through BITS.
- Make processing idempotent where possible (network retries and worker restarts happen).

## 6) Minimal worker loop (Python)

```python
import asyncio
import aiohttp

BASE = "http://bits-broker:9001"
WORK_TIMEOUT_MS = 30000
HEARTBEAT_PERIOD_SECS = 10

async def heartbeat_loop(session: aiohttp.ClientSession, job_id: str, stop: asyncio.Event):
    while not stop.is_set():
        await asyncio.sleep(HEARTBEAT_PERIOD_SECS)
        async with session.post(f"{BASE}/heartbeat/{job_id}") as resp:
            if resp.status == 404:
                stop.set()
                return

async def process_job(work: dict):
    req = work["request"]
    if "dataset" not in req:
        return "reject", {"reason": "dataset is required"}
    result = __import__("json").dumps({"ok": True, "dataset": req["dataset"]}).encode()
    return "data", {
        "content_type": "application/json",
        "body": result,
    }

async def worker():
    async with aiohttp.ClientSession() as session:
        while True:
            try:
                async with session.get(
                    f"{BASE}/work", params={"timeout_ms": WORK_TIMEOUT_MS}
                ) as resp:
                    if resp.status == 204:
                        continue
                    resp.raise_for_status()
                    work = await resp.json()
            except Exception:
                await asyncio.sleep(1.0)
                continue

            job_id = work["job_id"]
            stop = asyncio.Event()
            hb_task = asyncio.create_task(heartbeat_loop(session, job_id, stop))
            try:
                status, payload = await process_job(work)
                if status == "data":
                    async with session.post(
                        f"{BASE}/complete/data/{job_id}",
                        data=payload["body"],
                        headers={"Content-Type": payload["content_type"]},
                    ) as done:
                        if done.status not in (200, 404):
                            done.raise_for_status()
                elif status == "reject":
                    async with session.post(
                        f"{BASE}/complete/reject/{job_id}", json=payload
                    ) as done:
                        if done.status not in (200, 404):
                            done.raise_for_status()
            except Exception as exc:
                async with session.post(
                    f"{BASE}/complete/error/{job_id}",
                    json={"message": str(exc)},
                ):
                    pass
            finally:
                stop.set()
                await hb_task

if __name__ == "__main__":
    asyncio.run(worker())
```

## 7) Example: redirect to S3 download

If your worker uploads output to S3 (or another object store), return `redirect` instead of
streaming bytes through BITS:

```python
import aioboto3

async def process_job(work: dict) -> tuple[str, dict]:
    req = work["request"]
    key = f"results/{work['job_id']}.json"

    async with aioboto3.Session().client("s3") as s3:
        await s3.put_object(
            Bucket="my-results-bucket",
            Key=key,
            Body=b'{"status":"ready"}',
            ContentType="application/json",
        )
        url = await s3.generate_presigned_url(
            "get_object",
            Params={"Bucket": "my-results-bucket", "Key": key},
            ExpiresIn=3600,
        )

    return "redirect", {
        "location": url,
        "message": "Result stored in S3",
    }
```

The worker then posts this payload to `/complete/redirect/{job_id}`:

```json
{
  "location": "https://my-results-bucket.s3.amazonaws.com/results/abc.json?...",
  "message": "Result stored in S3"
}
```

## 8) Operational guidance

- Run the worker API on a trusted internal network. The remote pool endpoints do not implement
  authentication themselves.
- Scale throughput by running more workers polling `/work`.
- Use route dispatchers (for example `queue: cost_weighted`) to control which jobs workers
  receive first.
- Choose `heartbeat_timeout_secs` to match expected execution time and heartbeat cadence.

## 9) Reserved workers

Reserved workers are a group of workers that take **only priority jobs**, so priority users always
have capacity that normal work cannot use. They need a `lanes` queue (see
[Priority lanes](configuration.md#priority-lanes)).

### What the "reserved pool" is

A reserved pool is **not a second pool**. It is an extra *name* (an alias) for a path on the worker
server, registered onto the pool you already have:

| Path | Who polls it | Takes |
|---|---|---|
| `/mars/work` | general workers | priority jobs first, then normal jobs |
| `/mars_prio/work` | reserved workers | priority jobs only |

Both names are the same pool: one queue, one set of in-progress jobs, one heartbeat reaper. Every
worker endpoint (`work`, `heartbeat/{id}`, `complete/*`) exists under both names. You choose the
alias; it has no settings of its own.

### 1) Configure it on the broker

Add `reserved_pools` to the queue of a `type: remote` target, and say who is a priority user:

```yaml
bits:
  worker_server:
    host: "0.0.0.0"
    port: 9001

targets:
  mars:                              # the pool: workers poll /mars/work
    type: remote
    dispatcher:
      queue:
        type: lanes
        priority_roles:              # realm -> roles
          ecmwf: [priority]
        reserved_pools: [mars_prio]  # the alias: workers poll /mars_prio/work

routes:
  - default:
      - target::mars
```

- `reserved_pools` is a list. Every name in it behaves the same (priority jobs only, same pool);
  use several names only if you want separate worker groups that you can tell apart by URL.
- A name may use letters, digits, `_` and `-`. It must not be a target name or another target's
  reserved pool; the broker refuses to start otherwise.
- `reserved_pools` is only valid on `type: remote` targets with `queue: {type: lanes}`.

### 2) Start the reserved workers

A reserved worker is an ordinary worker started with the alias in its broker URL. Nothing else
differs, and no worker code change is needed:

```bash
# general worker
my-worker --broker-url http://broker:9001/mars
# reserved worker
my-worker --broker-url http://broker:9001/mars_prio --poll-timeout-ms 500
```

Use the same worker image and the same worker configuration for both, as long as the reserved
workers can run every priority job (a worker `reject` is not put back in the queue; it moves on to
the next route).

### 3) Set how many reserved workers there are

The broker has no setting for this. **The reserved capacity is however many workers poll the alias
path**: with Kubernetes, the replicas of the Deployment whose broker URL ends in the alias, times the
number of jobs each worker runs at once (its concurrency). Scale that Deployment the way you
scale any worker pool.

- Reserved workers never take normal jobs, so they sit idle when there is no priority work. That
  is the price of the guarantee: size the group for the priority load you want to protect, not for
  the total load.
- Scale on `bits.dispatcher.lane_workers_parked{class="reserved"}` (workers waiting for work) and
  `bits.dispatcher.lane_queue_wait.seconds{lane="priority"}`: parked reserved workers staying at
  zero while priority jobs wait means too few.
- Queues are per broker and a worker moves between brokers on each poll, so with several broker
  replicas a priority job can wait a few poll cycles for a poll to land on its broker. A short
  poll timeout on the reserved workers (for example 500 ms) and a few more workers than the
  minimum keep that wait small.

### How jobs are matched

- A priority job goes to a parked reserved worker first, so general capacity is kept for normal
  work. If none is parked, any general worker can take it.
- With no reserved worker running at all, general workers still serve priority jobs: nothing
  breaks when the group is scaled to zero, you just lose the guarantee.
- A normal job is only ever given to a general worker, and general workers take a normal job
  after every `max_priority_streak` priority jobs so a priority flood cannot starve the normal lane.

### Check it

- The broker logs `registered worker pool` for both `mars` and `mars_prio` at startup.
- `curl -i 'http://broker:9001/mars_prio/work?timeout_ms=0'` returns `204` (an unknown name
  returns `404`: a typo in the alias, or a broker without `reserved_pools`).
- Submit a job as a priority user and as a normal user: the priority job should be picked up by a
  reserved worker, the normal one only by a general worker. Priority users are identified by
  `auth.realm` and `auth.roles` on the job's user, as in `priority_roles`.

### Metrics

All labelled with the target's name as `pool`:

- `bits.dispatcher.lane_queue_wait.seconds` by `lane` and worker `class`
- `bits.dispatcher.lane_depth` by `lane`
- `bits.dispatcher.lane_workers_parked` by `class`
