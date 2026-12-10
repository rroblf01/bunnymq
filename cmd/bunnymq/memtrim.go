package main

import (
	"context"
	"runtime/debug"
	"runtime/metrics"
	"time"
)

// trimMemory returns freed heap memory to the operating system once the
// broker goes quiet after a busy period. Go's background scavenger releases
// it slowly, and garbage left by the burst waits for the next collection, so
// after a backlog is paged out or drained the process would keep its peak
// footprint for minutes. RabbitMQ gets the same effect by hibernating idle
// processes.
//
// Every tick it looks at how much was allocated since the last one: at least
// threshold means busy (returning memory then would only cost CPU, as it is
// reused soon). The first quiet tick after a busy one collects and returns
// the memory, once.
func trimMemory(ctx context.Context, every time.Duration, threshold uint64) {
	samples := []metrics.Sample{{Name: "/gc/heap/allocs:bytes"}}
	metrics.Read(samples)
	allocated := samples[0].Value.Uint64()
	busy := false
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		metrics.Read(samples)
		recent := samples[0].Value.Uint64() - allocated
		allocated = samples[0].Value.Uint64()
		switch {
		case recent >= threshold:
			busy = true
		case busy:
			busy = false
			debug.FreeOSMemory()
		}
	}
}
