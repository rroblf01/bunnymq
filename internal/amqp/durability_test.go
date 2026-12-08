package amqp_test

import (
	"testing"

	"github.com/rroblf01/bunnymq/internal/amqp"
	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/store"
)

// openDurableBroker starts a broker with fsynced writes on dir, so tests can
// close it and open the same data again.
func openDurableBroker(t *testing.T, dir string) (*broker.Broker, *amqp.Server) {
	t.Helper()
	au, err := auth.New(dir, []auth.SeedUser{{Name: "guest", Password: "guest", VHost: "/", Tags: []string{auth.TagAdministrator}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.New(dir)
	if err != nil {
		t.Fatal(err)
	}
	b, err := broker.New(broker.Config{DefaultVHost: "/", SyncWrites: true}, st, au)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		b.Close()
		st.Close()
	})
	return b, &amqp.Server{Broker: b, Config: amqp.ServerConfig{
		FrameMax: 131072, ChannelMax: 2047, Heartbeat: 60, MaxMessageSize: 16 << 20, Version: "test",
	}}
}

func vhost(t *testing.T, b *broker.Broker) *broker.VHost {
	t.Helper()
	v, ok := b.VHost("/")
	if !ok {
		t.Fatal("default vhost missing")
	}
	return v
}

func (c *testClient) declareDurable(id uint16, name string, args model.Table) {
	c.t.Helper()
	c.sendMethod(id, amqp.ClassQueue, amqp.QueueDeclare, func(w *amqp.Writer) {
		w.U16(0)
		w.ShortStr(name)
		w.U8(2) // durable
		w.Table(args)
	})
	if classID, methodID, _ := c.readMethod(id); classID != amqp.ClassQueue || methodID != amqp.QueueDeclareOk {
		c.t.Fatalf("expected queue.declare-ok, got %d.%d", classID, methodID)
	}
}

func (c *testClient) publishMode(id uint16, key string, body []byte, mode uint8) {
	c.t.Helper()
	c.sendMethod(id, amqp.ClassBasic, amqp.BasicPublish, func(w *amqp.Writer) {
		w.U16(0)
		w.ShortStr("")
		w.ShortStr(key)
		w.U8(0)
	})
	msg := &model.Message{Properties: model.Properties{DeliveryMode: mode, Headers: model.Table{"n": int32(len(body))}}}
	frames := amqp.EncodeFrame(amqp.FrameHeader, id, amqp.EncodeContentHeader(msg, uint64(len(body))))
	frames = append(frames, amqp.EncodeFrame(amqp.FrameBody, id, body)...)
	if _, err := c.conn.Write(frames); err != nil {
		c.t.Fatal(err)
	}
}

// readConfirms reads basic.ack/nack frames until every sequence number up to
// n is settled, checking that confirms arrive in order and that multiple
// acknowledgements never cover an already settled number.
func (c *testClient) readConfirms(id uint16, n uint64) (acked, nacked map[uint64]bool) {
	c.t.Helper()
	acked, nacked = map[uint64]bool{}, map[uint64]bool{}
	var settled uint64
	for settled < n {
		classID, methodID, r := c.readMethod(id)
		if classID != amqp.ClassBasic || (methodID != amqp.BasicAck && methodID != amqp.BasicNack) {
			c.t.Fatalf("expected a confirm, got %d.%d", classID, methodID)
		}
		tag := r.U64()
		multiple := r.U8()&1 != 0
		if tag <= settled {
			c.t.Fatalf("confirm for %d after %d was settled", tag, settled)
		}
		from := tag
		if multiple {
			from = settled + 1
		} else if tag != settled+1 {
			c.t.Fatalf("single confirm %d skips %d", tag, settled+1)
		}
		for s := from; s <= tag; s++ {
			if methodID == amqp.BasicAck {
				acked[s] = true
			} else {
				nacked[s] = true
			}
		}
		settled = tag
	}
	return acked, nacked
}

func TestConfirmsWaitForDiskInOrder(t *testing.T) {
	dir := t.TempDir()
	b, srv := openDurableBroker(t, dir)
	c := dialTest(t, srv)
	c.openChannel(1)
	c.declareDurable(1, "durable.confirms", nil)
	c.sendMethod(1, amqp.ClassConfirm, amqp.ConfirmSelect, func(w *amqp.Writer) { w.U8(0) })
	c.readMethod(1)

	// Persistent and transient messages interleave: transient ones need no
	// disk, yet their confirms must not overtake earlier persistent ones.
	const n = 2000
	for i := 0; i < n; i++ {
		mode := uint8(2)
		if i%3 == 0 {
			mode = 1
		}
		c.publishMode(1, "durable.confirms", []byte("message"), mode)
	}
	acked, nacked := c.readConfirms(1, n)
	if len(acked) != n || len(nacked) != 0 {
		t.Fatalf("acked %d, nacked %d of %d", len(acked), len(nacked), n)
	}
	q, _ := vhost(t, b).Queue("durable.confirms")
	if got := q.Info().Ready; got != n {
		t.Fatalf("ready = %d", got)
	}
	b.Close()

	// Every confirmed persistent message survives a restart.
	b2, _ := openDurableBroker(t, dir)
	q2, ok := vhost(t, b2).Queue("durable.confirms")
	if !ok {
		t.Fatal("durable queue lost")
	}
	if got, want := q2.Info().Ready, n-(n+2)/3; got != want {
		t.Fatalf("recovered %d persistent messages, want %d", got, want)
	}
}

func TestConfirmNackKeepsOrder(t *testing.T) {
	_, srv := openDurableBroker(t, t.TempDir())
	c := dialTest(t, srv)
	c.openChannel(1)
	c.declareDurable(1, "bounded", model.Table{"x-max-length": int32(2), "x-overflow": "reject-publish"})
	c.sendMethod(1, amqp.ClassConfirm, amqp.ConfirmSelect, func(w *amqp.Writer) { w.U8(0) })
	c.readMethod(1)
	for i := 0; i < 4; i++ {
		c.publishMode(1, "bounded", []byte("x"), 2)
	}
	acked, nacked := c.readConfirms(1, 4)
	if !acked[1] || !acked[2] || !nacked[3] || !nacked[4] {
		t.Fatalf("acked %v nacked %v", acked, nacked)
	}
}

func TestTransactionCommitIsDurable(t *testing.T) {
	dir := t.TempDir()
	b, srv := openDurableBroker(t, dir)
	c := dialTest(t, srv)
	c.openChannel(1)
	c.declareDurable(1, "tx.durable", nil)
	c.sendMethod(1, amqp.ClassTx, amqp.TxSelect, nil)
	c.readMethod(1)
	for i := 0; i < 10; i++ {
		c.publishMode(1, "tx.durable", []byte("tx"), 2)
	}
	c.sendMethod(1, amqp.ClassTx, amqp.TxCommit, nil)
	if classID, methodID, _ := c.readMethod(1); classID != amqp.ClassTx || methodID != amqp.TxCommitOk {
		t.Fatalf("expected tx.commit-ok, got %d.%d", classID, methodID)
	}
	b.Close()
	b2, _ := openDurableBroker(t, dir)
	q, _ := vhost(t, b2).Queue("tx.durable")
	if q == nil || q.Info().Ready != 10 {
		t.Fatalf("committed messages not recovered: %+v", q)
	}
}
