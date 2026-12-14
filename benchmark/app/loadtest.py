"""Drives the API: functional checks, then the throughput and latency run.

    python loadtest.py            run against $API_URL and save the result
    python loadtest.py --summary  compare the saved results side by side
"""
import json
import os
import sys
import time
from pathlib import Path

import httpx

API = os.environ.get("API_URL", "http://api:8000")
RESULTS = Path(os.environ.get("RESULTS_DIR", "/results"))
BROKER = os.environ.get("BROKER", "rabbitmq")


def wait_ready(client):
    deadline = time.monotonic() + 120
    while True:
        try:
            r = client.get("/health")
            if r.status_code == 200:
                return r.json()["broker"]
        except httpx.HTTPError:
            pass
        if time.monotonic() > deadline:
            sys.exit("the API did not become ready")
        time.sleep(1)


def run():
    tasks = int(os.environ.get("BENCH_TASKS", "5000"))
    samples = int(os.environ.get("BENCH_LATENCY_SAMPLES", "200"))
    with httpx.Client(base_url=API, timeout=900) as client:
        server = wait_ready(client)
        print(f"broker: {BROKER} ({server.get('product')} {server.get('version')}, "
              f"{server.get('information') or server.get('platform')})")

        checks = client.post("/checks").json()
        for c in checks["checks"]:
            mark = "ok  " if c["ok"] else "FAIL"
            print(f"  {mark} {c['name']:<15} {c['seconds']:>6.2f}s  {c['detail']}")

        client.post("/bench", json={"tasks": 200, "latency_samples": 0})  # warm up
        bench = client.post("/bench", json={"tasks": tasks, "latency_samples": samples}).json()
        lat = bench["latency_ms"]
        print(f"  {bench['tasks']} tasks: published at {bench['publish_per_second']}/s, "
              f"completed at {bench['tasks_per_second']}/s "
              f"({bench['total_seconds']} s, results {'correct' if bench['correct'] else 'WRONG'})")
        print(f"  round trip of one task: mean {lat['mean']} ms, p50 {lat['p50']} ms, "
              f"p95 {lat['p95']} ms, p99 {lat['p99']} ms")

    RESULTS.mkdir(parents=True, exist_ok=True)
    out = {"broker": BROKER, "server": server, "checks": checks, "bench": bench}
    (RESULTS / f"{BROKER}.json").write_text(json.dumps(out, indent=2))
    if not (checks["ok"] and bench["correct"]):
        sys.exit(1)


def memory(broker):
    """Memory as written by run.sh from `docker stats`, if present."""
    f = RESULTS / f"{broker}.mem"
    return f.read_text().strip() if f.exists() else "-"


def summary():
    runs = [json.loads(p.read_text()) for p in sorted(RESULTS.glob("*.json"))]
    if not runs:
        sys.exit("no results yet")
    rows = [
        ("functional checks", lambda r: f"{sum(c['ok'] for c in r['checks']['checks'])}/{len(r['checks']['checks'])}"),
        ("tasks", lambda r: str(r["bench"]["tasks"])),
        ("published / s", lambda r: str(r["bench"]["publish_per_second"])),
        ("completed / s", lambda r: str(r["bench"]["tasks_per_second"])),
        ("total (s)", lambda r: str(r["bench"]["total_seconds"])),
        ("latency p50 (ms)", lambda r: str(r["bench"]["latency_ms"]["p50"])),
        ("latency p95 (ms)", lambda r: str(r["bench"]["latency_ms"]["p95"])),
        ("broker memory idle", lambda r: memory(r["broker"] + ".idle")),
        ("broker memory after", lambda r: memory(r["broker"])),
    ]
    width = 22
    print("".ljust(width) + "".join(r["broker"].rjust(16) for r in runs))
    for label, value in rows:
        print(label.ljust(width) + "".join(value(r).rjust(16) for r in runs))


if __name__ == "__main__":
    summary() if "--summary" in sys.argv else run()
