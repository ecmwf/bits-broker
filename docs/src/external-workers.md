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

With a `lanes` queue (see [Priority lanes](configuration.md#priority-lanes)), a remote target can
list extra pool names in `queue.reserved_pools`:

```yaml
targets:
  mars:
    type: remote
    dispatcher:
      queue:
        type: lanes
        priority_roles:
          ecmwf: [priority]
        reserved_pools: [mars_prio]
```

Workers that poll `/mars/work` are general workers: they take priority jobs first, then normal
jobs. Workers that poll `/mars_prio/work` are reserved workers: they take only priority jobs.
Both paths are the same pool: one queue, one set of in-progress jobs, and every endpoint
(`work`, `heartbeat`, `complete/*`) exists under both names, so a reserved worker needs nothing
but a different `BROKER_URL`.

- Reserved capacity is exactly the number of reserved workers. They never take normal jobs, so
  priority jobs always have somewhere to run, and they never idle behind normal work.
- If no reserved worker is running, general workers still serve priority jobs.
- When a priority job arrives and a reserved worker is waiting, that worker gets it in
  preference to a general worker.
- Reserved pool names share the namespace of target names: a name already used by a target, or
  by another target's `reserved_pools`, is a configuration error.
- Reserved workers must be able to run every priority job. A worker `reject` is not put back in
  the queue; it moves on to the next route.
- Queues are per broker and workers move between brokers on every poll, so a priority job can
  wait for a poll to arrive on its broker. Give reserved workers a short poll timeout
  (for example 500 ms) to shorten that wait.

Metrics (all labelled with the target's name as `pool`):

- `bits.dispatcher.lane_queue_wait.seconds` by `lane` and worker `class`
- `bits.dispatcher.lane_depth` by `lane`
- `bits.dispatcher.lane_workers_parked` by `class`: workers currently waiting for a job, which is
  what to scale reserved workers on.
