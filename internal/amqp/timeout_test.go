package amqp_test

import (
	"strings"
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/amqp"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
)

var quorum = model.Table{"x-queue-type": "quorum"}

func withArgs(base model.Table, kv ...any) model.Table {
	t := model.Table{}
	for k, v := range base {
		t[k] = v
	}
	for i := 0; i < len(kv); i += 2 {
		t[kv[i].(string)] = kv[i+1]
	}
	return t
}

func (c *testClient) consumeArgs(id uint16, queue, tag string, args model.Table) {
	c.t.Helper()
	c.sendMethod(id, amqp.ClassBasic, amqp.BasicConsume, func(w *amqp.Writer) {
		w.U16(0)
		w.ShortStr(queue)
		w.ShortStr(tag)
		w.U8(0)
		w.Table(args)
	})
}

func depth(t *testing.T, b *broker.Broker, name string) (int, int) {
	t.Helper()
	q, ok := vhost(t, b).Queue(name)
	if !ok {
		t.Fatalf("no queue %s", name)
	}
	return q.Depth()
}

// With the default notify_consumer response, a quorum queue consumer that
// keeps a delivery past its timeout is cancelled and its messages go back to
// the queue, redelivered and in order; acknowledging the old deliveries is
// harmless, as in RabbitMQ 4.3.
func TestConsumerTimeoutCancelsConsumer(t *testing.T) {
	b, srv := newTestBroker(t)
	c := dialTest(t, srv)
	c.openChannel(1)
	c.declareDurable(1, "qq", withArgs(quorum, "x-consumer-timeout", int32(200)))
	for _, body := range []string{"m0", "m1", "m2"} {
		c.publishMode(1, "qq", []byte(body), 2)
	}
	c.consumeAck(1, "qq", "slow")
	var tags []uint64
	for range 3 {
		tag, _ := c.readDelivery(1)
		tags = append(tags, tag)
	}
	start := time.Now()
	classID, methodID, r := c.readMethod(1)
	if classID != amqp.ClassBasic || methodID != amqp.BasicCancel || r.ShortStr() != "slow" {
		t.Fatalf("expected basic.cancel for slow, got %d.%d", classID, methodID)
	}
	if waited := time.Since(start); waited > time.Second {
		t.Fatalf("cancelled after %v", waited)
	}
	if ready, unacked := depth(t, b, "qq"); ready != 3 || unacked != 0 {
		t.Fatalf("after timeout ready=%d unacked=%d", ready, unacked)
	}

	// Late acknowledgements are accepted and change nothing.
	c.ack(1, tags[0])
	c.sendMethod(1, amqp.ClassQueue, amqp.QueueDeclare, func(w *amqp.Writer) {
		w.U16(0)
		w.ShortStr("qq")
		w.U8(1)
		w.Table(nil)
	})
	if classID, methodID, _ := c.readMethod(1); classID != amqp.ClassQueue || methodID != amqp.QueueDeclareOk {
		t.Fatalf("late ack broke the channel: %d.%d", classID, methodID)
	}

	// The consumer stays registered without messages until it is cancelled.
	if q, _ := vhost(t, b).Queue("qq"); len(q.Consumers()) != 1 {
		t.Fatalf("consumers after timeout: %d", len(q.Consumers()))
	}
	c.sendMethod(1, amqp.ClassBasic, amqp.BasicCancel, func(w *amqp.Writer) {
		w.ShortStr("slow")
		w.U8(0)
	})
	if classID, methodID, _ := c.readMethod(1); classID != amqp.ClassBasic || methodID != amqp.BasicCancelOk {
		t.Fatalf("expected cancel-ok, got %d.%d", classID, methodID)
	}
	if q, _ := vhost(t, b).Queue("qq"); len(q.Consumers()) != 0 {
		t.Fatalf("consumers after cancel: %d", len(q.Consumers()))
	}

	other := dialTest(t, srv)
	other.openChannel(1)
	_, msg, ok := other.get(1, "qq", true)
	if !ok || string(msg.Body) != "m0" {
		t.Fatalf("first message after timeout: %v %q", ok, msg.Body)
	}
}

func TestConsumerTimeoutClosesChannel(t *testing.T) {
	b, srv := newTestBrokerWith(t, broker.Config{
		DefaultVHost: "/", ConsumerTimeout: 200 * time.Millisecond, ConsumerTimeoutClose: true,
	})
	c := dialTest(t, srv)
	c.openChannel(1)
	c.declareDurable(1, "qq", quorum)
	c.publishMode(1, "qq", []byte("m0"), 2)
	c.consumeAck(1, "qq", "slow")
	c.readDelivery(1)
	classID, methodID, r := c.readMethod(1)
	if classID != amqp.ClassChannel || methodID != amqp.ChannelClose {
		t.Fatalf("expected channel.close, got %d.%d", classID, methodID)
	}
	code, text := r.U16(), r.ShortStr()
	if code != amqp.ReplyPreconditionFail || !strings.HasPrefix(text, "PRECONDITION_FAILED - delivery acknowledgement on channel 1 timed out.") {
		t.Fatalf("close %d %q", code, text)
	}
	c.sendMethod(1, amqp.ClassChannel, amqp.ChannelCloseOk, nil)
	time.Sleep(50 * time.Millisecond)
	if ready, unacked := depth(t, b, "qq"); ready != 1 || unacked != 0 {
		t.Fatalf("after close ready=%d unacked=%d", ready, unacked)
	}
}

// RabbitMQ 4.3 enforces consumer timeouts only for quorum queues and refuses
// x-consumer-timeout elsewhere.
func TestConsumerTimeoutIgnoresClassicQueues(t *testing.T) {
	b, srv := newTestBrokerWith(t, broker.Config{DefaultVHost: "/", ConsumerTimeout: 50 * time.Millisecond})
	c := dialTest(t, srv)
	c.openChannel(1)
	c.declareDurable(1, "classic", nil)
	c.publishMode(1, "classic", []byte("m0"), 2)
	c.consumeAck(1, "classic", "slow")
	c.readDelivery(1)
	time.Sleep(200 * time.Millisecond)
	if ready, unacked := depth(t, b, "classic"); ready != 0 || unacked != 1 {
		t.Fatalf("classic queue delivery timed out: ready=%d unacked=%d", ready, unacked)
	}

	c.openChannel(2)
	c.consumeArgs(2, "classic", "", model.Table{"x-consumer-timeout": int32(10)})
	c.expectChannelClose(2, amqp.ReplyPreconditionFail)
	c.openChannel(3)
	c.sendMethod(3, amqp.ClassQueue, amqp.QueueDeclare, func(w *amqp.Writer) {
		w.U16(0)
		w.ShortStr("classic2")
		w.U8(2)
		w.Table(model.Table{"x-consumer-timeout": int32(10)})
	})
	c.expectChannelClose(3, amqp.ReplyPreconditionFail)
	c.openChannel(4)
	c.declareDurable(4, "qq", quorum)
	c.consumeArgs(4, "qq", "", model.Table{"x-consumer-timeout": int32(-1)})
	c.expectChannelClose(4, amqp.ReplyPreconditionFail)
}

// A timed-out basic.get delivery goes back to the queue with a new delivery,
// so acknowledging the old one does not settle the message's next delivery.
func TestConsumerTimeoutReturnsGets(t *testing.T) {
	b, srv := newTestBrokerWith(t, broker.Config{DefaultVHost: "/", ConsumerTimeout: 100 * time.Millisecond})
	c := dialTest(t, srv)
	c.openChannel(1)
	c.declareDurable(1, "qq", quorum)
	c.publishMode(1, "qq", []byte("m0"), 2)
	first, _, ok := c.get(1, "qq", false)
	if !ok {
		t.Fatal("no message")
	}
	time.Sleep(250 * time.Millisecond)
	if ready, _ := depth(t, b, "qq"); ready != 1 {
		t.Fatalf("timed-out get not returned: ready=%d", ready)
	}
	_, msg, ok := c.get(1, "qq", false)
	if !ok || string(msg.Body) != "m0" {
		t.Fatal("returned message not delivered again")
	}
	c.ack(1, first)
	time.Sleep(20 * time.Millisecond)
	if _, unacked := depth(t, b, "qq"); unacked != 1 {
		t.Fatalf("the stale ack settled the new delivery: unacked=%d", unacked)
	}
}
