package amqp_test

import (
	"errors"
	"net"
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/amqp"
	"github.com/rroblf01/bunnymq/internal/broker"
)

func connectionStates(b *broker.Broker) []string {
	var out []string
	for _, c := range b.Connections() {
		out = append(out, c.State)
	}
	return out
}

func waitState(t *testing.T, b *broker.Broker, want string) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		for _, s := range connectionStates(b) {
			if s == want {
				return
			}
		}
	}
	t.Fatalf("no connection in state %q: %v", want, connectionStates(b))
}

// While a resource alarm is in effect a connection is "blocking"; its first
// publish blocks it: the broker sends connection.blocked and stops reading
// from it until the alarm clears, as RabbitMQ does.
func TestAlarmBlocksPublishingConnection(t *testing.T) {
	b, srv := newTestBroker(t)
	c := dialTest(t, srv)
	c.openChannel(1)
	c.declareQueue(1, "q")

	b.Alarms().Set(broker.AlarmMemory, true)
	waitState(t, b, "blocking")

	c.publish(1, "", "q", []byte("during alarm"))
	classID, methodID, r := c.readMethod(0)
	if classID != amqp.ClassConnection || methodID != amqp.ConnectionBlocked {
		t.Fatalf("expected connection.blocked, got %d.%d", classID, methodID)
	}
	if reason := r.ShortStr(); reason != "low on memory" {
		t.Fatalf("blocked reason %q", reason)
	}
	waitState(t, b, "blocked")

	// The reader is paused: a declare gets no answer while the alarm lasts.
	c.sendMethod(1, amqp.ClassQueue, amqp.QueueDeclare, func(w *amqp.Writer) {
		w.U16(0)
		w.ShortStr("q")
		w.U8(1) // passive
		w.Table(nil)
	})
	_ = c.conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	var ne net.Error
	if _, err := amqp.ReadFrame(c.br, 131072); !errors.As(err, &ne) || !ne.Timeout() {
		t.Fatalf("expected no frame while blocked, got %v", err)
	}
	_ = c.conn.SetReadDeadline(time.Now().Add(5 * time.Second))

	b.Alarms().Set(broker.AlarmMemory, false)
	if classID, methodID, _ := c.readMethod(0); classID != amqp.ClassConnection || methodID != amqp.ConnectionUnblocked {
		t.Fatalf("expected connection.unblocked, got %d.%d", classID, methodID)
	}
	classID, methodID, r = c.readMethod(1)
	if classID != amqp.ClassQueue || methodID != amqp.QueueDeclareOk {
		t.Fatalf("expected declare-ok, got %d.%d", classID, methodID)
	}
	_ = r.ShortStr()
	if n := r.U32(); n != 1 {
		t.Fatalf("the publish that blocked the connection was not kept: %d messages", n)
	}
	waitState(t, b, "running")
}
