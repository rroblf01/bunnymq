# Soak test

`run.sh` checks that BunnyMQ loses nothing and keeps its memory flat. It runs
three phases.

1. **Crash.** Four publishers send persistent messages with confirms to a
   classic and a quorum queue. Bodies are 100 B to 16 KiB. Four consumers
   acknowledge them and pause regularly, so a backlog builds up. Meanwhile a
   churn thread opens and closes connections, exclusive queues and
   auto-delete exchanges. Every `SOAK_KILL_EVERY` seconds the broker is
   killed (`kill -9`), or alternately restarted with `SIGTERM`. At the end
   the queues are drained and every confirmed message must have arrived
   intact. Duplicates are allowed after a crash.
2. **Disk alarm.** The data directory is a 256 MiB tmpfs and the limit is
   100 MB. 2 MiB messages must be blocked by the disk alarm before the disk
   fills. Once the queue is drained, the publisher resumes and nothing is
   lost.
3. **Full disk.** A 128 MiB tmpfs with almost no alarm margin fills up
   completely. The broker must stay up, lose no confirmed message and accept
   messages again once the queue is drained.

The report then compares the broker's peak memory over each lifetime, between
restarts. The test fails if the last peak is far above the second; the first
lifetime starts cold, so it is not used as the baseline.

## Safety

Everything runs in containers, and `docker compose down -v` removes them and
their data at the end, even if the test is interrupted. The limits:

| Container | CPU | Memory | Processes | Disk |
|---|---|---|---|---|
| Broker | 2 | 1 GB | 1024 | Crash phase: a Docker volume, bounded by `SOAK_MAX_BACKLOG` (about 300 MB by default). Disk phases: a tmpfs of 256 or 128 MiB. |
| Test client | 1 | 256 MB | 256 | — |

`kill -9` reaches only the broker's process inside its container.

For long runs, use the `soak` workflow in GitHub Actions: it runs on a
disposable runner and uploads `results/` as an artifact.

## Usage

```sh
test/soak/run.sh                               # 10 minutes, a crash every 2
SOAK_DURATION=3600 test/soak/run.sh            # one hour
SOAK_PHASES="disk enospc" test/soak/run.sh     # only the disk phases
BROKER_IMAGE=rabbitmq:4.3.8-management test/soak/run.sh   # the same on RabbitMQ
```

| Variable | Default | Effect |
|---|---|---|
| `SOAK_DURATION` | `600` | Seconds of the crash phase |
| `SOAK_KILL_EVERY` | `120` | Seconds between kills or restarts |
| `SOAK_RATE` | `600` | Messages per second, all publishers together |
| `SOAK_PUBLISHERS` | `4` | Publisher connections |
| `SOAK_MAX_BACKLOG` | `50000` | Publishers wait above this many unconsumed messages |
| `SOAK_PAUSE_EVERY` / `SOAK_PAUSE_FOR` | `150` / `30` | Consumer pauses, in seconds |
| `SOAK_PHASES` | `run disk enospc` | Phases to run |
| `BROKER_IMAGE` | `bunnymq:soak`, built from this repository | Broker under test |

## RabbitMQ 4.3.8 for comparison

On the disk phases, RabbitMQ blocks publishers with 29 MB free (BunnyMQ: 43
MB). On a full disk, its vhost goes down: the confirmed messages become
unavailable and logins are refused until it is restarted. BunnyMQ holds back
the confirms of messages it could not write and writes them once the disk
has room again.
