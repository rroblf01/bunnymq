package stomp

import (
	"bufio"
	"bytes"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
)

// A subscriber that stops reading its socket must not stall a queue it shares
// with other subscribers: once its connection has enough pending data, the
// queue skips it and keeps delivering to the others.
func TestSlowSubscriberDoesNotBlockQueue(t *testing.T) {
	b, srv := testBroker(t)
	subscribe := func(id string) (net.Conn, *bufio.Reader) {
		nc, br := dialSTOMP(t, srv)
		sendSTOMP(t, nc, "CONNECT", map[string]string{"accept-version": "1.2", "host": "/", "login": "guest", "passcode": "guest"}, "")
		if f, err := readFrame(br); err != nil || f.command != "CONNECTED" {
			t.Fatalf("connect: %v %#v", err, f)
		}
		sendSTOMP(t, nc, "SUBSCRIBE", map[string]string{"id": id, "destination": "/queue/shared", "ack": "auto", "receipt": "r"}, "")
		if f, err := readFrame(br); err != nil || f.command != "RECEIPT" {
			t.Fatalf("subscribe: %v %#v", err, f)
		}
		return nc, br
	}
	subscribe("slow") // and never read again
	fast, br := subscribe("fast")

	var received atomic.Int64
	go func() {
		for {
			f, err := readFrame(br)
			if err != nil {
				return
			}
			if f.command == "MESSAGE" {
				received.Add(1)
			}
			_ = fast.SetDeadline(time.Now().Add(5 * time.Second))
		}
	}()

	v, _ := b.VHost("/")
	const n = 10000 // 640 MB in 64 KB messages, beyond what socket buffers absorb
	body := bytes.Repeat([]byte("x"), 64<<10)
	for i := 0; i < n; i++ {
		if _, err := v.Publish("", "shared", &model.Message{RoutingKey: "shared", Body: body}); err != nil {
			t.Fatal(err)
		}
	}
	// Fail when deliveries stall, not when they are slow (as under -race).
	last, stalled := received.Load(), time.Now().Add(3*time.Second)
	for received.Load() < n-1000 && time.Now().Before(stalled) {
		time.Sleep(10 * time.Millisecond)
		if got := received.Load(); got != last {
			last, stalled = got, time.Now().Add(3*time.Second)
		}
	}
	if got := received.Load(); got < n-1000 {
		t.Fatalf("the fast subscriber got %d of %d messages: the slow one blocks the queue", got, n)
	}
}
