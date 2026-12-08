package amqp

import (
	"sync"
	"sync/atomic"
)

// confirmTracker sends publisher confirms once messages are durable. Messages
// become durable out of order (a transient message needs no disk, a
// persistent one waits for the next fsync), but confirms are sent in sequence
// order, coalesced with multiple=true, as RabbitMQ does. A dedicated
// goroutine writes them so the store's syncer never blocks on a slow client.
type confirmTracker struct {
	ch *channel

	mu      sync.Mutex
	next    uint64          // lowest sequence number not yet confirmed
	done    map[uint64]bool // completed numbers above next: true ack, false nack
	frames  [][]byte
	acked   uint64
	kick    chan struct{}
	stop    chan struct{}
	stopped bool
}

func newConfirmTracker(ch *channel) *confirmTracker {
	t := &confirmTracker{
		ch: ch, next: 1, done: make(map[uint64]bool),
		kick: make(chan struct{}, 1), stop: make(chan struct{}),
	}
	go t.loop()
	return t
}

// complete records the outcome of message seq and queues the confirms that
// became sendable.
func (t *confirmTracker) complete(seq uint64, ack bool) {
	t.mu.Lock()
	if t.stopped || seq < t.next {
		t.mu.Unlock()
		return
	}
	t.done[seq] = ack
	if seq != t.next {
		t.mu.Unlock()
		return
	}
	var runStart, runEnd uint64
	flush := func() {
		if runEnd == 0 {
			return
		}
		t.frames = append(t.frames, t.frame(BasicAck, runEnd, runEnd > runStart))
		t.acked += runEnd - runStart + 1
		runStart, runEnd = 0, 0
	}
	for {
		ok, found := t.done[t.next]
		if !found {
			break
		}
		delete(t.done, t.next)
		if ok {
			if runEnd == 0 {
				runStart = t.next
			}
			runEnd = t.next
		} else {
			flush()
			t.frames = append(t.frames, t.frame(BasicNack, t.next, false))
		}
		t.next++
	}
	flush()
	t.mu.Unlock()
	select {
	case t.kick <- struct{}{}:
	default:
	}
}

func (t *confirmTracker) frame(method uint16, tag uint64, multiple bool) []byte {
	w := NewWriter()
	w.U64(tag)
	if multiple {
		w.U8(1)
	} else {
		w.U8(0)
	}
	if method == BasicNack {
		w.U8(0) // requeue bit, unused by publishers
	}
	return EncodeFrame(FrameMethod, t.ch.id, EncodeMethod(ClassBasic, method, w.Bytes()))
}

func (t *confirmTracker) loop() {
	for {
		select {
		case <-t.stop:
			return
		case <-t.kick:
		}
		t.mu.Lock()
		frames := t.frames
		acked := t.acked
		t.frames = nil
		t.acked = 0
		t.mu.Unlock()
		if len(frames) == 0 {
			continue
		}
		if t.ch.conn.send(frames) != nil {
			return
		}
		t.ch.conn.srv.Broker.Stats().Confirmed.Add(acked)
	}
}

func (t *confirmTracker) close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.stopped {
		t.stopped = true
		close(t.stop)
	}
}

// publishConfirm joins the two events a confirm waits for: the message being
// durable, and the publish having been routed (so a basic.return goes out
// before the basic.ack, and a rejection is known).
type publishConfirm struct {
	pending  atomic.Int32
	rejected atomic.Bool
}
