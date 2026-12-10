package main

import (
	"context"
	"runtime/metrics"
	"testing"
	"time"
)

// TestTrimMemoryAfterBurst allocates and drops a large heap, like a drained
// backlog, and checks that once allocation stops the trimmer collects the
// garbage and gives the memory back, without waiting for the next collection
// or the scavenger.
func TestTrimMemoryAfterBurst(t *testing.T) {
	held := func() uint64 {
		s := []metrics.Sample{
			{Name: "/memory/classes/heap/free:bytes"},
			{Name: "/memory/classes/heap/objects:bytes"},
		}
		metrics.Read(s)
		return s[0].Value.Uint64() + s[1].Value.Uint64()
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// 200 MB is busy for an 8 MB threshold unless allocating it spans 25
	// ticks (12 s), even with the race detector on a loaded machine.
	go trimMemory(ctx, 500*time.Millisecond, 8<<20)
	// Many small objects, like message bodies.
	big := make([][]byte, 200000)
	for i := range big {
		big[i] = make([]byte, 1000)
	}
	if held() < 150<<20 {
		t.Fatalf("burst holds only %d MiB", held()>>20)
	}
	big = nil
	deadline := time.Now().Add(5 * time.Second)
	for held() > 48<<20 {
		if time.Now().After(deadline) {
			t.Fatalf("heap still holds %d MiB", held()>>20)
		}
		time.Sleep(20 * time.Millisecond)
	}
	_ = big
}
