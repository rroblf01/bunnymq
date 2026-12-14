# FastAPI + Celery benchmark

A FastAPI application that queues Celery tasks, with a Celery worker, run on
RabbitMQ 4.3.8 or on BunnyMQ. The `BROKER` variable picks the broker; nothing
else changes between the two: the service name, `rabbitmq.conf`,
`enabled_plugins`, healthcheck and connection URL are the same. Results come
back over the broker too (Celery's `rpc://` backend), so the broker is the
only dependency.

Everything runs in Docker. This folder is excluded from BunnyMQ's image build
context (`.dockerignore`).

## Run both and compare

```sh
benchmark/run.sh
```

`run.sh` builds `bunnymq:local` from this repository and runs the same
workload on each broker, one after the other. For each broker it does the
following:

1. Runs the functional checks.
2. Queues `BENCH_TASKS` tasks and waits for their results.
3. Measures the round trip of single tasks.
4. Records the broker container's memory when idle and after the run.

Then it prints the results side by side:

```
                               bunnymq        rabbitmq
functional checks                10/10           10/10
tasks                             5000            5000
published / s                     1734            1470
completed / s                     1265            1117
total (s)                        3.951           4.475
latency p50 (ms)                  1.38            1.68
latency p95 (ms)                  1.67            2.12
broker memory idle            8.117MiB        178.1MiB
broker memory after           16.31MiB        151.9MiB
```

The single-broker form, the published image and a larger task count are
selected like this:

```sh
benchmark/run.sh bunnymq
BUNNYMQ_IMAGE=ghcr.io/rroblf01/bunnymq:latest benchmark/run.sh
BENCH_TASKS=20000 WORKER_CONCURRENCY=16 benchmark/run.sh
```

The API publishes from one thread, so tasks per second mostly measure the
Celery client and worker. Latency and memory show the broker more directly.

## Use it by hand

```sh
cd benchmark
docker compose up -d --build --wait                   # RabbitMQ
BROKER=bunnymq docker compose up -d --build --wait    # BunnyMQ (published image)
```

These ports are exposed on the host:

| Port | Service | Override |
|------|---------|----------|
| `8000` | API, with interactive docs at `/docs` | `API_PORT` |
| `15672` | Broker management UI (`bench` / `bench`) | `MANAGEMENT_PORT` |

Some example API calls:

```sh
curl localhost:8000/health                       # which broker answered
curl -X POST localhost:8000/tasks/add -H 'content-type: application/json' -d '{"x": 2, "y": 3}'
curl localhost:8000/tasks/<id>
curl -X POST localhost:8000/checks               # functional checks
curl -X POST localhost:8000/bench -H 'content-type: application/json' -d '{"tasks": 5000}'
```

To run the load test against the running stack, and to stop it:

```sh
docker compose run --rm loadtest
docker compose down -v
```

## What the checks cover

| Check | What it does |
|---|---|
| `result` | Returns a task's result. |
| `chain` | Runs a chain of tasks. |
| `group` | Runs 50 tasks in parallel. |
| `retry` | Retries a task three times before it succeeds. |
| `failure` | Reports a task's exception to the caller. |
| `countdown` | Runs a task 2 s later (unacknowledged deliveries held by the worker). |
| `routing` | Routes a task to a second queue (`slow`). |
| `large_payload` | Sends a 1 MiB argument. |
| `remote_control` | Pings and inspects the worker over the pidbox fanout exchange and reply queues. |
| `revoke` | Revokes a task that is waiting for its countdown. |

Chords are not covered: the `rpc://` backend does not support them.

## Variables

| Variable | Default | Effect |
|---|---|---|
| `BROKER` | `rabbitmq` | `rabbitmq` or `bunnymq` |
| `RABBITMQ_IMAGE` | `rabbitmq:4.3.8-management` | RabbitMQ image |
| `BUNNYMQ_IMAGE` | `ghcr.io/rroblf01/bunnymq:latest` (`bunnymq:local` in `run.sh`) | BunnyMQ image |
| `BENCH_TASKS` | `5000` | Tasks in the throughput run |
| `BENCH_LATENCY_SAMPLES` | `200` | Single-task round trips measured |
| `WORKER_CONCURRENCY` | `8` | Celery worker processes |
| `CELERY_PREFETCH` | `4` | Celery's `worker_prefetch_multiplier` |
| `API_PORT` / `MANAGEMENT_PORT` | `8000` / `15672` | Host ports |
