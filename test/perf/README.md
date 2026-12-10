# Performance comparison with RabbitMQ

`run.sh` starts BunnyMQ (built from the repository) and RabbitMQ 4.3.8 one after
the other, with the same CPU limit, and drives both with
[PerfTest](https://perftest.rabbitmq.com/), RabbitMQ's own load generator, and
its stream protocol counterpart, stream-perf-test. It
runs in Docker; nothing is installed on the host.

```sh
test/perf/run.sh                 # both brokers
test/perf/run.sh bunnymq         # only one
DURATION=30 BACKLOG=1000000 BROKER_CPUS=2 test/perf/run.sh
```

Scenarios, all with 1 KB messages:

| Name | What it measures |
| --- | --- |
| `transient` | 1 producer, 1 auto-ack consumer, transient messages |
| `confirm` | 1 producer with publisher confirms (200 in flight), 1 consumer with manual acks, persistent messages on a durable queue |
| `multi-4x4` | the same with 4 producers, 4 consumers and 4 queues |
| `stream-amqp` | 1 producer with confirms and 1 consumer (prefetch 200) on a stream queue over AMQP 0-9-1 |
| `stream-protocol` | 1 producer and 1 consumer over the stream protocol (port 5552), with RabbitMQ's stream-perf-test; latency is its 95th percentile (it reports no median), in µs |
| `backlog-fill` / `backlog-drain` | publish `BACKLOG` persistent messages with no consumer, then consume them |
| `memory` | broker memory (from `docker stats`) when idle, 15 s after the load and 15 s after the backlog is queued; it includes the kernel memory charged to the container for the page cache of the files it wrote |

Throughput is PerfTest's average rate; latency is the median consumer latency.
Scenarios with persistent messages wait for fsync, so their results follow the
disk's fsync latency and can vary noticeably from one run to the next (an
occasional slow fsync stalls publishers that wait for confirms, on both
brokers). Run them several times before drawing conclusions.
