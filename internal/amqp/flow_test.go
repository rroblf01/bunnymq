package amqp_test

import (
	"bytes"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/amqp"
	"github.com/rroblf01/bunnymq/internal/model"
)

// A consumer that stops reading its socket must not stall a queue it shares
// with other consumers: once its connection has enough pending data, the queue
// skips it and keeps delivering to the others.
func TestSlowConsumerDoesNotBlockQueue(t *testing.T) {
	b, srv := newTestBroker(t)
	v, _ := b.VHost("/")
	if _, err := v.DeclareQueue("shared", false, false, false, false, nil, ""); err != nil {
		t.Fatal(err)
	}
	slow := dialTest(t, srv)
	slow.openChannel(1)
	slow.consume(1, "shared", "slow") // and never read again

	fast := dialTest(t, srv)
	fast.openChannel(1)
	fast.consume(1, "shared", "fast")
	var received atomic.Int64
	go func() {
		for {
			f, err := amqp.ReadFrame(fast.br, 131072)
			if err != nil {
				return
			}
			if f.Type == amqp.FrameMethod {
				received.Add(1)
			}
			_ = fast.conn.SetDeadline(time.Now().Add(5 * time.Second))
		}
	}()

	const n = 10000 // 640 MB in 64 KB messages, beyond what socket buffers absorb
	body := bytes.Repeat([]byte("x"), 64<<10)
	for i := 0; i < n; i++ {
		if _, err := v.Publish("", "shared", &model.Message{RoutingKey: "shared", Body: body}); err != nil {
			t.Fatal(err)
		}
	}
	// Blocked means the fast consumer stops getting messages, not that it is
	// slow: a loaded CI machine with the race detector moves 640 MB slowly.
	last, progressed := received.Load(), time.Now()
	for received.Load() < n-1000 && time.Since(progressed) < 3*time.Second {
		time.Sleep(10 * time.Millisecond)
		if got := received.Load(); got != last {
			last, progressed = got, time.Now()
		}
	}
	if got := received.Load(); got < n-1000 {
		t.Fatalf("the fast consumer got %d of %d messages: the slow one blocks the queue", got, n)
	}
}
