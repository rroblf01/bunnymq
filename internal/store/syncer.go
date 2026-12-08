package store

import (
	"sync"
	"time"
)

// syncer commits the queue logs with pending data. Commits of different
// queues run in parallel; while one batch is being fsynced, new appends
// accumulate for the next one, so the number of fsyncs depends on the disk's
// latency, not on the message rate.
type syncer struct {
	mu      sync.Mutex
	dirty   map[*QueueLog]bool // value: someone waits for durability
	kick    chan struct{}
	stop    chan struct{}
	stopped chan struct{}
}

func newSyncer() *syncer {
	s := &syncer{
		dirty:   make(map[*QueueLog]bool),
		kick:    make(chan struct{}, 1),
		stop:    make(chan struct{}),
		stopped: make(chan struct{}),
	}
	go s.loop()
	return s
}

// mark schedules a commit of l. Data nobody waits for is committed at the
// next idle tick instead of immediately, so publishes without confirms do not
// cause an fsync each.
func (s *syncer) mark(l *QueueLog, urgent bool) {
	s.mu.Lock()
	s.dirty[l] = s.dirty[l] || urgent
	s.mu.Unlock()
	if urgent {
		select {
		case s.kick <- struct{}{}:
		default:
		}
	}
}

func (s *syncer) forget(l *QueueLog) {
	s.mu.Lock()
	delete(s.dirty, l)
	s.mu.Unlock()
}

func (s *syncer) close() {
	select {
	case <-s.stop:
	default:
		close(s.stop)
	}
	<-s.stopped
}

func (s *syncer) loop() {
	defer close(s.stopped)
	tick := time.NewTicker(idleSyncInterval / 4)
	defer tick.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-s.kick:
			s.run(true)
		case <-tick.C:
			s.run(false)
		}
	}
}

// run commits the dirty logs: with urgent, only those someone waits for
// (the others ride along when they are also dirty); on a tick, all of them.
func (s *syncer) run(urgent bool) {
	s.mu.Lock()
	if len(s.dirty) == 0 {
		s.mu.Unlock()
		return
	}
	logs := make([]*QueueLog, 0, len(s.dirty))
	for l, waiting := range s.dirty {
		if urgent && !waiting {
			continue
		}
		logs = append(logs, l)
		delete(s.dirty, l)
	}
	s.mu.Unlock()

	commit := func(l *QueueLog) {
		if pending, _ := l.commitPending(false); pending {
			s.mark(l, false)
		}
	}
	if len(logs) == 1 {
		commit(logs[0])
		return
	}
	var wg sync.WaitGroup
	for _, l := range logs {
		wg.Add(1)
		go func(l *QueueLog) {
			defer wg.Done()
			commit(l)
		}(l)
	}
	wg.Wait()
}
