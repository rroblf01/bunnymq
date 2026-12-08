package amqp_test

import (
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/amqp"
	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
)

// consumeAck starts a consumer in manual acknowledgement mode.
func (c *testClient) consumeAck(id uint16, queue, tag string) {
	c.t.Helper()
	c.sendMethod(id, amqp.ClassBasic, amqp.BasicConsume, func(w *amqp.Writer) {
		w.U16(0)
		w.ShortStr(queue)
		w.ShortStr(tag)
		w.U8(0)
		w.Table(nil)
	})
	classID, methodID, _ := c.readMethod(id)
	if classID != amqp.ClassBasic || methodID != amqp.BasicConsumeOk {
		c.t.Fatalf("expected consume-ok, got %d.%d", classID, methodID)
	}
}

// readDelivery reads a basic.deliver and its content, returning the tag.
func (c *testClient) readDelivery(id uint16) (uint64, *model.Message) {
	c.t.Helper()
	classID, methodID, r := c.readMethod(id)
	if classID != amqp.ClassBasic || methodID != amqp.BasicDeliver {
		c.t.Fatalf("expected basic.deliver, got %d.%d", classID, methodID)
	}
	_ = r.ShortStr()
	tag := r.U64()
	return tag, c.readContent()
}

func (c *testClient) expectChannelClose(id uint16, code uint16) {
	c.t.Helper()
	classID, methodID, r := c.readMethod(id)
	if classID != amqp.ClassChannel || methodID != amqp.ChannelClose {
		c.t.Fatalf("expected channel.close, got %d.%d", classID, methodID)
	}
	if got := r.U16(); got != code {
		c.t.Fatalf("channel.close code=%d (%s), want %d", got, r.ShortStr(), code)
	}
	c.sendMethod(id, amqp.ClassChannel, amqp.ChannelCloseOk, nil)
}

func TestDeliveryTagsStartAtOne(t *testing.T) {
	_, srv := newTestBroker(t)
	c := dialTest(t, srv)
	c.openChannel(1)
	c.declareQueue(1, "tags")
	c.consume(1, "tags", "ctag")
	c.publish(1, "", "tags", []byte("x"))
	if tag, _ := c.readDelivery(1); tag != 1 {
		t.Fatalf("first delivery tag=%d, want 1", tag)
	}
	c.publish(1, "", "tags", []byte("y"))
	if tag, _ := c.readDelivery(1); tag != 2 {
		t.Fatalf("second delivery tag=%d, want 2", tag)
	}
}

func TestChannelErrorKeepsConnectionOpen(t *testing.T) {
	_, srv := newTestBroker(t)
	c := dialTest(t, srv)
	c.openChannel(1)
	// The second publish is already in flight when the broker closes the
	// channel; it must be discarded, not treated as a connection error.
	c.publish(1, "missing", "k", []byte("a"))
	c.publish(1, "missing", "k", []byte("b"))
	c.expectChannelClose(1, amqp.ReplyNotFound)
	c.openChannel(2)
	c.declareQueue(2, "still.alive")
}

func TestUnackedMessagesAreRequeuedWhenChannelCloses(t *testing.T) {
	_, srv := newTestBroker(t)
	c := dialTest(t, srv)
	c.openChannel(1)
	c.declareQueue(1, "requeue")
	c.consumeAck(1, "requeue", "ctag")
	c.publish(1, "", "requeue", []byte("x"))
	c.readDelivery(1)
	c.sendMethod(1, amqp.ClassChannel, amqp.ChannelClose, func(w *amqp.Writer) {
		w.U16(200)
		w.ShortStr("bye")
		w.U16(0)
		w.U16(0)
	})
	if classID, methodID, _ := c.readMethod(1); classID != amqp.ClassChannel || methodID != amqp.ChannelCloseOk {
		t.Fatalf("expected close-ok, got %d.%d", classID, methodID)
	}
	c.openChannel(2)
	time.Sleep(20 * time.Millisecond)
	if _, msg, ok := c.get(2, "requeue", true); !ok || string(msg.Body) != "x" {
		t.Fatal("unacked message was not requeued when its channel closed")
	}
}

func TestDeliveriesStayAckableAfterCancel(t *testing.T) {
	_, srv := newTestBroker(t)
	c := dialTest(t, srv)
	c.openChannel(1)
	c.declareQueue(1, "cancel")
	c.consumeAck(1, "cancel", "ctag")
	c.publish(1, "", "cancel", []byte("x"))
	tag, _ := c.readDelivery(1)
	c.sendMethod(1, amqp.ClassBasic, amqp.BasicCancel, func(w *amqp.Writer) {
		w.ShortStr("ctag")
		w.U8(0)
	})
	if classID, methodID, _ := c.readMethod(1); classID != amqp.ClassBasic || methodID != amqp.BasicCancelOk {
		t.Fatalf("expected cancel-ok, got %d.%d", classID, methodID)
	}
	c.ack(1, tag)
	// A queue.declare round trip proves the ack did not close the channel.
	c.declareQueue(1, "cancel")
	if _, _, ok := c.get(1, "cancel", true); ok {
		t.Fatal("acked message is still in the queue")
	}
}

func TestTransactionalAcks(t *testing.T) {
	_, srv := newTestBroker(t)
	c := dialTest(t, srv)
	c.openChannel(1)
	c.declareQueue(1, "txq")
	c.publish(1, "", "txq", []byte("x"))
	c.sendMethod(1, amqp.ClassTx, amqp.TxSelect, nil)
	c.readMethod(1)
	tag, _, ok := c.get(1, "txq", false)
	if !ok {
		t.Fatal("no message")
	}
	c.ack(1, tag)
	c.sendMethod(1, amqp.ClassTx, amqp.TxRollback, nil)
	c.readMethod(1)
	// After rollback the delivery is outstanding again and can be acked.
	c.ack(1, tag)
	c.sendMethod(1, amqp.ClassTx, amqp.TxCommit, nil)
	if classID, methodID, _ := c.readMethod(1); classID != amqp.ClassTx || methodID != amqp.TxCommitOk {
		t.Fatalf("expected commit-ok, got %d.%d", classID, methodID)
	}
	if _, _, ok := c.get(1, "txq", true); ok {
		t.Fatal("committed ack did not remove the message")
	}
}

func TestPublisherConfirmNackOnRejectPublish(t *testing.T) {
	b, srv := newTestBroker(t)
	v, _ := b.VHost("/")
	if _, err := v.DeclareQueue("full", false, false, false, false, model.Table{"x-max-length": int32(1), "x-overflow": "reject-publish"}, ""); err != nil {
		t.Fatal(err)
	}
	c := dialTest(t, srv)
	c.openChannel(1)
	c.sendMethod(1, amqp.ClassConfirm, amqp.ConfirmSelect, func(w *amqp.Writer) { w.U8(0) })
	c.readMethod(1)
	c.publish(1, "", "full", []byte("first"))
	if _, methodID, _ := c.readMethod(1); methodID != amqp.BasicAck {
		t.Fatalf("first publish: method %d, want ack", methodID)
	}
	c.publish(1, "", "full", []byte("second"))
	if _, methodID, _ := c.readMethod(1); methodID != amqp.BasicNack {
		t.Fatalf("second publish: method %d, want nack", methodID)
	}
}

func TestExclusiveQueueFromAnotherConnection(t *testing.T) {
	_, srv := newTestBroker(t)
	owner := dialTest(t, srv)
	owner.openChannel(1)
	owner.sendMethod(1, amqp.ClassQueue, amqp.QueueDeclare, func(w *amqp.Writer) {
		w.U16(0)
		w.ShortStr("mine")
		w.U8(4) // exclusive
		w.Table(nil)
	})
	owner.readMethod(1)

	other := dialTest(t, srv)
	other.openChannel(1)
	other.sendMethod(1, amqp.ClassBasic, amqp.BasicGet, func(w *amqp.Writer) {
		w.U16(0)
		w.ShortStr("mine")
		w.U8(1)
	})
	other.expectChannelClose(1, amqp.ReplyResourceLocked)
}

func TestDeleteMissingQueueAndExchangeSucceeds(t *testing.T) {
	_, srv := newTestBroker(t)
	c := dialTest(t, srv)
	c.openChannel(1)
	c.sendMethod(1, amqp.ClassQueue, amqp.QueueDelete, func(w *amqp.Writer) {
		w.U16(0)
		w.ShortStr("nope")
		w.U8(0)
	})
	if classID, methodID, r := c.readMethod(1); classID != amqp.ClassQueue || methodID != amqp.QueueDeleteOk || r.U32() != 0 {
		t.Fatalf("queue.delete of a missing queue: %d.%d", classID, methodID)
	}
	c.sendMethod(1, amqp.ClassExchange, amqp.ExchangeDelete, func(w *amqp.Writer) {
		w.U16(0)
		w.ShortStr("nope")
		w.U8(0)
	})
	if classID, methodID, _ := c.readMethod(1); classID != amqp.ClassExchange || methodID != amqp.ExchangeDeleteOk {
		t.Fatalf("exchange.delete of a missing exchange: %d.%d", classID, methodID)
	}
}

func TestPermissionsFollowRabbitMQ(t *testing.T) {
	b, srv := newTestBroker(t)
	// app may write and read but not configure, and may publish only through
	// the default exchange.
	if err := b.Auth().Add("app", "secret", nil, []auth.Permission{{
		VHost: "/", Configure: "^$", Write: "^(amq\\.default|q)$", Read: "^(q|amq\\.direct)$",
	}}); err != nil {
		t.Fatal(err)
	}
	v, _ := b.VHost("/")
	v.DeclareQueue("q", false, false, false, false, nil, "")
	c := dialAs(t, srv, "app", "secret")
	c.openChannel(1)
	// queue.bind needs write on the queue and read on the exchange.
	c.sendMethod(1, amqp.ClassQueue, amqp.QueueBind, func(w *amqp.Writer) {
		w.U16(0)
		w.ShortStr("q")
		w.ShortStr("amq.direct")
		w.ShortStr("k")
		w.U8(0)
		w.Table(nil)
	})
	if classID, methodID, _ := c.readMethod(1); classID != amqp.ClassQueue || methodID != amqp.QueueBindOk {
		t.Fatalf("queue.bind: %d.%d", classID, methodID)
	}
	// The default exchange is checked as amq.default, not as the queue name.
	c.publish(1, "", "q", []byte("x"))
	// queue.purge needs read.
	c.sendMethod(1, amqp.ClassQueue, amqp.QueuePurge, func(w *amqp.Writer) {
		w.U16(0)
		w.ShortStr("q")
		w.U8(0)
	})
	if classID, methodID, r := c.readMethod(1); classID != amqp.ClassQueue || methodID != amqp.QueuePurgeOk || r.U32() != 1 {
		t.Fatalf("queue.purge: %d.%d", classID, methodID)
	}
}

func TestManagementConnectionHooks(t *testing.T) {
	b, srv := newTestBroker(t)
	c := dialTest(t, srv)
	c.openChannel(1)
	c.declareQueue(1, "hooks")
	c.consumeAck(1, "hooks", "ctag")

	conns := b.Connections()
	if len(conns) != 1 {
		t.Fatalf("connections = %d", len(conns))
	}
	info := conns[0]
	if info.ClientProperties["product"] != "test" || info.Local == "" || info.Close == nil {
		t.Fatalf("connection info = %+v", info)
	}
	chans := info.ChannelInfo()
	if len(chans) != 1 || chans[0].Number != 1 || chans[0].Consumers != 1 {
		t.Fatalf("channels = %+v", chans)
	}
	v, _ := b.VHost("/")
	q, _ := v.Queue("hooks")
	ref, ok := q.Consumers()[0].Sink.(broker.ChannelRef)
	if !ok {
		t.Fatal("AMQP consumers do not expose their channel")
	}
	if id, n := ref.ChannelRef(); id != info.ID || n != 1 {
		t.Fatalf("channel ref = %d/%d, want %d/1", id, n, info.ID)
	}

	if !b.CloseConnection(info.ID, "maintenance") {
		t.Fatal("CloseConnection = false")
	}
	classID, methodID, r := c.readMethod(0)
	if classID != amqp.ClassConnection || methodID != amqp.ConnectionClose {
		t.Fatalf("expected connection.close, got %d.%d", classID, methodID)
	}
	if code, text := r.U16(), r.ShortStr(); code != amqp.ReplyConnectionForced || text != "CONNECTION_FORCED - maintenance" {
		t.Fatalf("close = %d %q", code, text)
	}
	deadline := time.Now().Add(2 * time.Second)
	for len(b.Connections()) != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n := len(b.Connections()); n != 0 {
		t.Fatalf("connection still registered after force close (%d)", n)
	}
}
