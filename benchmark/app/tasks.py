"""Celery application and tasks. The broker comes from CELERY_BROKER_URL;
results travel back over the broker too (rpc:// backend), so nothing but
the broker is involved. That backend does not support chords."""
import os
import time

from celery import Celery

app = Celery(
    "benchmark",
    broker=os.environ.get("CELERY_BROKER_URL", "amqp://bench:bench@broker:5672//"),
    backend="rpc://",
)
app.conf.update(
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    task_acks_late=True,
    worker_prefetch_multiplier=int(os.environ.get("CELERY_PREFETCH", "4")),
    broker_connection_retry_on_startup=True,
    task_routes={"tasks.slow": {"queue": "slow"}},
    result_expires=3600,
)


@app.task
def add(x, y):
    return x + y


@app.task
def echo(payload):
    return len(payload)


@app.task
def slow(seconds):
    time.sleep(seconds)
    return seconds


@app.task
def boom():
    raise ValueError("boom")


@app.task(bind=True, max_retries=5)
def flaky(self, failures):
    """Fails `failures` times before succeeding; returns the retry count."""
    if self.request.retries < failures:
        raise self.retry(exc=RuntimeError("not yet"), countdown=0.05)
    return self.request.retries
