package amqp_test

import (
	"strings"
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/amqp"
	"github.com/rroblf01/bunnymq/internal/model"
)

func (c *testClient) publishProps(id uint16, key string, mandatory bool, props model.Properties, body []byte) {
	c.t.Helper()
	c.sendMethod(id, amqp.ClassBasic, amqp.BasicPublish, func(w *amqp.Writer) {
		w.U16(0)
		w.ShortStr("")
		w.ShortStr(key)
		if mandatory {
			w.U8(1)
		} else {
			w.U8(0)
		}
	})
	frames := amqp.EncodeFrame(amqp.FrameHeader, id, amqp.EncodeContentHeader(&model.Message{Properties: props}, uint64(len(body))))
	frames = append(frames, amqp.EncodeFrame(amqp.FrameBody, id, body)...)
	if _, err := c.conn.Write(frames); err != nil {
		c.t.Fatal(err)
	}
}

const replyTo = "amq.rabbitmq.reply-to"

func TestDirectReplyTo(t *testing.T) {
	_, srv := newTestBroker(t)
	client := dialTest(t, srv)
	client.openChannel(1)
	client.consume(1, replyTo, "replies")

	server := dialTest(t, srv)
	server.openChannel(1)
	server.declareQueue(1, "rpc")

	client.publishProps(1, "rpc", false, model.Properties{ReplyTo: replyTo, CorrelationID: "c1"}, []byte("request"))
	var req *model.Message
	for deadline := time.Now().Add(2 * time.Second); req == nil; {
		if _, m, ok := server.get(1, "rpc", true); ok {
			req = m
		} else if time.Now().After(deadline) {
			t.Fatal("request not queued")
		}
	}
	addr := req.Properties.ReplyTo
	if !strings.HasPrefix(addr, replyTo+".") {
		t.Fatalf("reply_to not rewritten: %q", addr)
	}

	// The address passes a passive declare, as clients check it.
	server.sendMethod(1, amqp.ClassQueue, amqp.QueueDeclare, func(w *amqp.Writer) {
		w.U16(0)
		w.ShortStr(addr)
		w.U8(1)
		w.Table(nil)
	})
	if classID, methodID, r := server.readMethod(1); classID != amqp.ClassQueue || methodID != amqp.QueueDeclareOk || r.ShortStr() != addr {
		t.Fatalf("passive declare of the reply address: %d.%d", classID, methodID)
	}

	server.publishProps(1, addr, true, model.Properties{CorrelationID: "c1"}, []byte("response"))
	classID, methodID, r := client.readMethod(1)
	if classID != amqp.ClassBasic || methodID != amqp.BasicDeliver {
		t.Fatalf("expected basic.deliver, got %d.%d", classID, methodID)
	}
	if tag := r.ShortStr(); tag != "replies" {
		t.Fatalf("consumer tag %q", tag)
	}
	_ = r.U64()
	_ = r.U8()
	if ex, key := r.ShortStr(), r.ShortStr(); ex != "" || key != addr {
		t.Fatalf("delivered with exchange %q key %q", ex, key)
	}
	if msg := client.readContent(); string(msg.Body) != "response" || msg.Properties.CorrelationID != "c1" {
		t.Fatalf("reply %q %#v", msg.Body, msg.Properties)
	}

	// After basic.cancel the address still routes, and replies are dropped;
	// once the channel closes, mandatory replies come back.
	client.sendMethod(1, amqp.ClassBasic, amqp.BasicCancel, func(w *amqp.Writer) {
		w.ShortStr("replies")
		w.U8(0)
	})
	if classID, methodID, _ := client.readMethod(1); classID != amqp.ClassBasic || methodID != amqp.BasicCancelOk {
		t.Fatalf("expected cancel-ok, got %d.%d", classID, methodID)
	}
	client.sendMethod(1, amqp.ClassChannel, amqp.ChannelClose, func(w *amqp.Writer) {
		w.U16(200)
		w.ShortStr("bye")
		w.U16(0)
		w.U16(0)
	})
	if classID, methodID, _ := client.readMethod(1); classID != amqp.ClassChannel || methodID != amqp.ChannelCloseOk {
		t.Fatalf("expected close-ok, got %d.%d", classID, methodID)
	}
	server.publishProps(1, addr, true, model.Properties{}, []byte("late"))
	if classID, methodID, r := server.readMethod(1); classID != amqp.ClassBasic || methodID != amqp.BasicReturn || r.U16() != 312 {
		t.Fatalf("expected basic.return NO_ROUTE, got %d.%d", classID, methodID)
	}
	server.readContent()
}

func TestDirectReplyToErrors(t *testing.T) {
	_, srv := newTestBroker(t)
	c := dialTest(t, srv)

	// The reply consumer must not acknowledge.
	c.openChannel(1)
	c.sendMethod(1, amqp.ClassBasic, amqp.BasicConsume, func(w *amqp.Writer) {
		w.U16(0)
		w.ShortStr(replyTo)
		w.ShortStr("")
		w.U8(0)
		w.Table(nil)
	})
	c.expectChannelClose(1, amqp.ReplyPreconditionFail)
}

func TestDirectReplyToRequiresConsumer(t *testing.T) {
	_, srv := newTestBroker(t)
	c := dialTest(t, srv)
	c.openChannel(1)
	c.publishProps(1, "anything", false, model.Properties{ReplyTo: replyTo}, []byte("x"))
	c.expectChannelClose(1, amqp.ReplyPreconditionFail)

	c.openChannel(2)
	c.consume(2, replyTo, "a")
	c.sendMethod(2, amqp.ClassBasic, amqp.BasicConsume, func(w *amqp.Writer) {
		w.U16(0)
		w.ShortStr(replyTo)
		w.ShortStr("b")
		w.U8(2)
		w.Table(nil)
	})
	c.expectChannelClose(2, amqp.ReplyPreconditionFail)
}
