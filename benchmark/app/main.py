"""FastAPI front end that queues Celery tasks on the broker.

Celery's result backend is thread-local, so every Celery call runs on one
dedicated thread: results fetched in one request stay visible to the next.
"""
import asyncio
import statistics
import time
from concurrent.futures import ThreadPoolExecutor

from celery import chain, group
from celery.result import AsyncResult, ResultSet
from fastapi import FastAPI
from pydantic import BaseModel, Field

from tasks import add, app as celery_app, boom, echo, flaky, slow

api = FastAPI(title="Celery benchmark")
celery_thread = ThreadPoolExecutor(max_workers=1)


async def on_celery(fn, *args):
    return await asyncio.get_running_loop().run_in_executor(celery_thread, fn, *args)


def broker_info():
    with celery_app.connection_for_write() as conn:
        conn.ensure_connection(max_retries=1)
        props = conn.connection.server_properties
    keys = ("product", "version", "platform", "information")
    return {k: props.get(k) for k in keys}


@api.get("/health")
async def health():
    return {"status": "ok", "broker": await on_celery(broker_info)}


class AddIn(BaseModel):
    x: int
    y: int


@api.post("/tasks/add")
async def queue_add(body: AddIn):
    res = await on_celery(add.delay, body.x, body.y)
    return {"id": res.id}


@api.get("/tasks/{task_id}")
async def task_status(task_id: str):
    def status():
        res = AsyncResult(task_id, app=celery_app)
        ready = res.ready()
        return {"id": task_id, "state": res.state,
                "result": res.result if ready and res.successful() else None}
    return await on_celery(status)


# Functional checks: each returns a detail and raises AssertionError on failure.

def check_result():
    assert add.delay(2, 3).get(timeout=10) == 5
    return "2 + 3 = 5"


def check_chain():
    got = chain(add.s(1, 2), add.s(3), add.s(4)).delay().get(timeout=10)
    assert got == 10, got
    return "((1 + 2) + 3) + 4 = 10"


def check_group():
    got = group(add.s(i, i) for i in range(50)).delay().get(timeout=20)
    assert got == [2 * i for i in range(50)], got
    return "50 tasks in parallel"


def check_retry():
    got = flaky.delay(3).get(timeout=20)
    assert got == 3, got
    return "succeeded after 3 retries"


def check_failure():
    res = boom.delay()
    res.get(timeout=10, propagate=False)
    assert res.state == "FAILURE", res.state
    assert isinstance(res.result, ValueError), repr(res.result)
    return "ValueError reported to the caller"


def check_countdown():
    start = time.monotonic()
    add.apply_async((1, 1), countdown=2).get(timeout=15)
    waited = time.monotonic() - start
    assert waited >= 1.9, waited
    return f"ran after {waited:.2f} s (countdown 2 s)"


def check_routing():
    assert slow.delay(0.1).get(timeout=10) == 0.1
    return "task routed to the 'slow' queue"


def check_large_payload():
    size = 1024 * 1024
    assert echo.delay("x" * size).get(timeout=20) == size
    return "1 MiB argument"


def check_remote_control():
    replies = celery_app.control.ping(timeout=2)
    assert replies, "no worker answered"
    queues = celery_app.control.inspect(timeout=2).active_queues() or {}
    names = {q["name"] for qs in queues.values() for q in qs}
    assert {"celery", "slow"} <= names, names
    return f"{len(replies)} worker(s) answered, consuming {sorted(names)}"


def check_revoke():
    res = add.apply_async((1, 1), countdown=2)
    res.revoke()
    res.get(timeout=10, propagate=False)  # the worker reports it when due
    assert res.state == "REVOKED", res.state
    return "task revoked before its countdown ended"


CHECKS = [check_result, check_chain, check_group, check_retry,
          check_failure, check_countdown, check_routing, check_large_payload,
          check_remote_control, check_revoke]


def run_checks():
    out = []
    for check in CHECKS:
        name = check.__name__.removeprefix("check_")
        start = time.monotonic()
        try:
            detail, ok = check(), True
        except Exception as exc:  # report every check, even after a failure
            detail, ok = f"{type(exc).__name__}: {exc}", False
        out.append({"name": name, "ok": ok, "detail": detail,
                    "seconds": round(time.monotonic() - start, 3)})
    return out


@api.post("/checks")
async def checks():
    results = await on_celery(run_checks)
    return {"ok": all(r["ok"] for r in results), "checks": results}


class BenchIn(BaseModel):
    tasks: int = Field(5000, ge=1, le=1_000_000)
    latency_samples: int = Field(200, ge=0, le=10_000)


def run_bench(n, samples):
    start = time.monotonic()
    pending = [add.delay(i, i) for i in range(n)]
    published = time.monotonic()
    values = ResultSet(pending).get(timeout=600)
    done = time.monotonic()
    ok = values == [2 * i for i in range(n)]

    latencies = []
    for i in range(samples):
        t = time.monotonic()
        add.delay(i, 1).get(timeout=10)
        latencies.append((time.monotonic() - t) * 1000)
    latencies.sort()

    def pct(p):
        return round(latencies[min(len(latencies) - 1, int(p * len(latencies)))], 2) if latencies else None

    return {
        "tasks": n,
        "correct": ok,
        "publish_seconds": round(published - start, 3),
        "publish_per_second": round(n / max(published - start, 1e-9)),
        "total_seconds": round(done - start, 3),
        "tasks_per_second": round(n / max(done - start, 1e-9)),
        "latency_ms": {"samples": samples,
                       "mean": round(statistics.fmean(latencies), 2) if latencies else None,
                       "p50": pct(0.50), "p95": pct(0.95), "p99": pct(0.99)},
    }


@api.post("/bench")
async def bench(body: BenchIn):
    return await on_celery(run_bench, body.tasks, body.latency_samples)
