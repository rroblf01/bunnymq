package amqp_test

import (
	"bufio"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/amqp"
	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/store"
)

type testClient struct {
	t    *testing.T
	conn net.Conn
	br   *bufio.Reader
	user string
	pass string
}

func newTestBroker(t *testing.T) (*broker.Broker, *amqp.Server) {
	t.Helper()
	return newTestBrokerWith(t, broker.Config{DefaultVHost: "/", SyncWrites: false})
}

func newTestBrokerWith(t *testing.T, cfg broker.Config) (*broker.Broker, *amqp.Server) {
	t.Helper()
	dir := t.TempDir()
	au, err := auth.New(dir, []auth.SeedUser{{Name: "guest", Password: "guest", VHost: "/", Tags: []string{auth.TagAdministrator}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.New(dir)
	if err != nil {
		t.Fatal(err)
	}
	b, err := broker.New(cfg, st, au)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Close)
	srv := &amqp.Server{Broker: b, Config: amqp.ServerConfig{
		FrameMax: 131072, ChannelMax: 2047, Heartbeat: 60,
		MaxMessageSize: 16 << 20, Version: "test",
	}}
	return b, srv
}

func dialTest(t *testing.T, srv *amqp.Server) *testClient {
	t.Helper()
	return dialAs(t, srv, "guest", "guest")
}

func dialAs(t *testing.T, srv *amqp.Server, user, pass string) *testClient {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		srv.Serve(conn, bufio.NewReader(conn))
	}()
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	c := &testClient{t: t, conn: conn, br: bufio.NewReader(conn), user: user, pass: pass}
	if _, err := conn.Write([]byte(amqp.ProtocolHeader)); err != nil {
		t.Fatal(err)
	}
	c.handshake()
	return c
}

func (c *testClient) readMethod(channel uint16) (uint16, uint16, *amqp.Reader) {
	c.t.Helper()
	for {
		f, err := amqp.ReadFrame(c.br, 131072)
		if err != nil {
			c.t.Fatal(err)
		}
		if f.Type == amqp.FrameHeartbeat {
			continue
		}
		if f.Type != amqp.FrameMethod || f.Channel != channel {
			c.t.Fatalf("expected method on channel %d, got type=%d channel=%d", channel, f.Type, f.Channel)
		}
		classID, methodID, r, err := amqp.DecodeMethod(f.Payload)
		if err != nil {
			c.t.Fatal(err)
		}
		return classID, methodID, r
	}
}

func (c *testClient) sendMethod(channel uint16, classID, methodID uint16, fn func(*amqp.Writer)) {
	c.t.Helper()
	w := amqp.NewWriter()
	if fn != nil {
		fn(w)
	}
	frame := amqp.EncodeFrame(amqp.FrameMethod, channel, amqp.EncodeMethod(classID, methodID, w.Bytes()))
	if _, err := c.conn.Write(frame); err != nil {
		c.t.Fatal(err)
	}
}

func (c *testClient) handshake() {
	c.t.Helper()
	classID, methodID, r := c.readMethod(0)
	if classID != amqp.ClassConnection || methodID != amqp.ConnectionStart {
		c.t.Fatalf("expected connection.start, got %d.%d", classID, methodID)
	}
	_ = r.U8()
	_ = r.U8()
	_ = r.Table()
	_ = r.LongStr()
	_ = r.LongStr()
	if r.Err() != nil {
		c.t.Fatal(r.Err())
	}
	c.sendMethod(0, amqp.ClassConnection, amqp.ConnectionStartOk, func(w *amqp.Writer) {
		w.Table(model.Table{"product": "test", "capabilities": model.Table{"connection.blocked": true}})
		w.ShortStr("PLAIN")
		w.LongStr([]byte("\x00" + c.user + "\x00" + c.pass))
		w.ShortStr("en_US")
	})
	classID, methodID, r = c.readMethod(0)
	if classID != amqp.ClassConnection || methodID != amqp.ConnectionTune {
		c.t.Fatalf("expected connection.tune, got %d.%d", classID, methodID)
	}
	_ = r.U16()
	_ = r.U32()
	_ = r.U16()
	c.sendMethod(0, amqp.ClassConnection, amqp.ConnectionTuneOk, func(w *amqp.Writer) {
		w.U16(2047)
		w.U32(131072)
		w.U16(0)
	})
	c.sendMethod(0, amqp.ClassConnection, amqp.ConnectionOpen, func(w *amqp.Writer) {
		w.ShortStr("/")
		w.ShortStr("")
		w.U8(0)
	})
	classID, methodID, _ = c.readMethod(0)
	if classID != amqp.ClassConnection || methodID != amqp.ConnectionOpenOk {
		c.t.Fatalf("expected connection.open-ok, got %d.%d", classID, methodID)
	}
}

func (c *testClient) openChannel(id uint16) {
	c.t.Helper()
	c.sendMethod(id, amqp.ClassChannel, amqp.ChannelOpen, func(w *amqp.Writer) { w.ShortStr("") })
	classID, methodID, _ := c.readMethod(id)
	if classID != amqp.ClassChannel || methodID != amqp.ChannelOpenOk {
		c.t.Fatalf("expected channel.open-ok, got %d.%d", classID, methodID)
	}
}

func (c *testClient) declareQueue(id uint16, name string) {
	c.t.Helper()
	c.sendMethod(id, amqp.ClassQueue, amqp.QueueDeclare, func(w *amqp.Writer) {
		w.U16(0)
		w.ShortStr(name)
		w.U8(0) // passive, durable, exclusive, auto-delete, no-wait
		w.Table(nil)
	})
	classID, methodID, r := c.readMethod(id)
	if classID != amqp.ClassQueue || methodID != amqp.QueueDeclareOk {
		c.t.Fatalf("expected queue.declare-ok, got %d.%d", classID, methodID)
	}
	_ = r.ShortStr()
	_ = r.U32()
	_ = r.U32()
}

func (c *testClient) publish(id uint16, exchange, key string, body []byte) {
	c.t.Helper()
	c.sendMethod(id, amqp.ClassBasic, amqp.BasicPublish, func(w *amqp.Writer) {
		w.U16(0)
		w.ShortStr(exchange)
		w.ShortStr(key)
		w.U8(0)
	})
	props := model.Properties{ContentType: "text/plain", DeliveryMode: 1, Headers: model.Table{"x-test": "yes"}}
	header := amqp.EncodeFrame(amqp.FrameHeader, id, amqp.EncodeContentHeader(&model.Message{Properties: props}, uint64(len(body))))
	if _, err := c.conn.Write(header); err != nil {
		c.t.Fatal(err)
	}
	if len(body) > 0 {
		if _, err := c.conn.Write(amqp.EncodeFrame(amqp.FrameBody, id, body)); err != nil {
			c.t.Fatal(err)
		}
	}
}

func (c *testClient) get(id uint16, queue string, noAck bool) (uint64, *model.Message, bool) {
	c.t.Helper()
	c.sendMethod(id, amqp.ClassBasic, amqp.BasicGet, func(w *amqp.Writer) {
		w.U16(0)
		w.ShortStr(queue)
		if noAck {
			w.U8(1)
		} else {
			w.U8(0)
		}
	})
	classID, methodID, r := c.readMethod(id)
	if classID != amqp.ClassBasic {
		c.t.Fatalf("unexpected class %d", classID)
	}
	if methodID == amqp.BasicGetEmpty {
		return 0, nil, false
	}
	if methodID != amqp.BasicGetOk {
		c.t.Fatalf("expected basic.get-ok, got %d", methodID)
	}
	tag := r.U64()
	_ = r.U8()
	exchange := r.ShortStr()
	key := r.ShortStr()
	_ = r.U32()
	if r.Err() != nil {
		c.t.Fatal(r.Err())
	}
	// Content header.
	f, err := amqp.ReadFrame(c.br, 131072)
	if err != nil {
		c.t.Fatal(err)
	}
	if f.Type != amqp.FrameHeader {
		c.t.Fatalf("expected header frame, got %d", f.Type)
	}
	size, props, err := amqp.DecodeContentHeader(f.Payload)
	if err != nil {
		c.t.Fatal(err)
	}
	var body []byte
	for uint64(len(body)) < size {
		f, err = amqp.ReadFrame(c.br, 131072)
		if err != nil {
			c.t.Fatal(err)
		}
		if f.Type != amqp.FrameBody {
			c.t.Fatalf("expected body frame, got %d", f.Type)
		}
		body = append(body, f.Payload...)
	}
	return tag, &model.Message{Exchange: exchange, RoutingKey: key, Properties: props, Body: body}, true
}

func (c *testClient) ack(id uint16, tag uint64) {
	c.t.Helper()
	c.sendMethod(id, amqp.ClassBasic, amqp.BasicAck, func(w *amqp.Writer) {
		w.U64(tag)
		w.U8(0)
	})
}

func TestPublishGetAck(t *testing.T) {
	b, srv := newTestBroker(t)
	defer b.Close()
	c := dialTest(t, srv)
	c.openChannel(1)
	c.declareQueue(1, "test.queue")
	c.publish(1, "", "test.queue", []byte("hello bunny"))

	tag, msg, ok := c.get(1, "test.queue", false)
	if !ok {
		t.Fatal("expected a message")
	}
	if string(msg.Body) != "hello bunny" {
		t.Fatalf("unexpected body %q", msg.Body)
	}
	if msg.Properties.ContentType != "text/plain" {
		t.Fatalf("unexpected content type %q", msg.Properties.ContentType)
	}
	if msg.Properties.Headers["x-test"] != "yes" {
		t.Fatalf("unexpected headers %#v", msg.Properties.Headers)
	}
	c.ack(1, tag)
	// The queue should now be empty.
	time.Sleep(20 * time.Millisecond)
	if _, _, ok := c.get(1, "test.queue", true); ok {
		t.Fatal("message was not acked")
	}
}

func TestTopicRouting(t *testing.T) {
	dir := t.TempDir()
	au, _ := auth.New(dir, []auth.SeedUser{{Name: "guest", Password: "guest", VHost: "/", Tags: []string{auth.TagAdministrator}}}, nil)
	st, _ := store.New(dir)
	b, err := broker.New(broker.Config{DefaultVHost: "/", SyncWrites: false}, st, au)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	v, _ := b.VHost("/")
	if _, err := v.DeclareQueue("q", false, false, false, false, nil, ""); err != nil {
		t.Fatal(err)
	}
	if err := v.BindQueue("q", "amq.topic", "stock.*.nyse", nil); err != nil {
		t.Fatal(err)
	}
	n, perr := v.Publish("amq.topic", "stock.ibm.nyse", &model.Message{Body: []byte("x")})
	if perr != nil || n != 1 {
		t.Fatalf("routed=%d err=%v", n, perr)
	}
	if n, _ := v.Publish("amq.topic", "stock.ibm.lse", &model.Message{Body: []byte("x")}); n != 0 {
		t.Fatalf("unexpected route count %d", n)
	}
}

func TestFrameRoundTrip(t *testing.T) {
	w := amqp.NewWriter()
	w.Table(model.Table{"a": int32(1), "b": "two", "c": []any{true, "x"}})
	r := amqp.NewReader(w.Bytes())
	tab := r.Table()
	if r.Err() != nil {
		t.Fatal(r.Err())
	}
	if tab["a"] != int32(1) || tab["b"] != "two" {
		t.Fatalf("bad table %#v", tab)
	}
}

func TestPropertiesRoundTrip(t *testing.T) {
	msg := &model.Message{Properties: model.Properties{
		ContentType: "application/json", DeliveryMode: 2, Priority: 5,
		CorrelationID: "abc", Headers: model.Table{"n": int64(7)},
		Timestamp: 1234,
	}}
	payload := amqp.EncodeContentHeader(msg, 10)
	size, props, err := amqp.DecodeContentHeader(payload)
	if err != nil || size != 10 {
		t.Fatalf("size=%d err=%v", size, err)
	}
	if props.ContentType != "application/json" || props.DeliveryMode != 2 || props.Priority != 5 || props.CorrelationID != "abc" {
		t.Fatalf("bad props %#v", props)
	}
}

func TestReadFrameRejectsBadEnd(t *testing.T) {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint32(buf[3:7], 0)
	buf[7] = 0
	r := bufio.NewReader(io.NopCloser(bytesReader(buf)))
	if _, err := amqp.ReadFrame(r, 131072); err == nil {
		t.Fatal("expected error")
	}
}

type sliceReader struct {
	b []byte
	i int
}

func (s *sliceReader) Read(p []byte) (int, error) {
	if s.i >= len(s.b) {
		return 0, io.EOF
	}
	n := copy(p, s.b[s.i:])
	s.i += n
	return n, nil
}
func (s *sliceReader) Close() error     { return nil }
func bytesReader(b []byte) *sliceReader { return &sliceReader{b: b} }

func (c *testClient) consume(id uint16, queue, tag string) {
	c.t.Helper()
	c.sendMethod(id, amqp.ClassBasic, amqp.BasicConsume, func(w *amqp.Writer) {
		w.U16(0)
		w.ShortStr(queue)
		w.ShortStr(tag)
		w.U8(2) // no-ack
		w.Table(nil)
	})
	classID, methodID, r := c.readMethod(id)
	if classID != amqp.ClassBasic || methodID != amqp.BasicConsumeOk {
		c.t.Fatalf("expected consume-ok, got %d.%d", classID, methodID)
	}
	_ = r.ShortStr()
}

func (c *testClient) readContent() *model.Message {
	c.t.Helper()
	f, err := amqp.ReadFrame(c.br, 131072)
	if err != nil {
		c.t.Fatal(err)
	}
	if f.Type != amqp.FrameHeader {
		c.t.Fatalf("expected header, got %d", f.Type)
	}
	size, props, err := amqp.DecodeContentHeader(f.Payload)
	if err != nil {
		c.t.Fatal(err)
	}
	var body []byte
	for uint64(len(body)) < size {
		f, err = amqp.ReadFrame(c.br, 131072)
		if err != nil {
			c.t.Fatal(err)
		}
		if f.Type != amqp.FrameBody {
			c.t.Fatalf("expected body, got %d", f.Type)
		}
		body = append(body, f.Payload...)
	}
	return &model.Message{Properties: props, Body: body}
}

func TestConsumeDeliver(t *testing.T) {
	b, srv := newTestBroker(t)
	defer b.Close()
	c := dialTest(t, srv)
	c.openChannel(1)
	c.declareQueue(1, "consume.queue")
	c.consume(1, "consume.queue", "ctag")
	c.publish(1, "", "consume.queue", []byte("delivered"))
	classID, methodID, r := c.readMethod(1)
	if classID != amqp.ClassBasic || methodID != amqp.BasicDeliver {
		t.Fatalf("expected deliver, got %d.%d", classID, methodID)
	}
	_ = r.ShortStr()
	tag := r.U64()
	_ = r.U8()
	_ = r.ShortStr()
	_ = r.ShortStr()
	msg := c.readContent()
	if string(msg.Body) != "delivered" {
		t.Fatalf("body=%q", msg.Body)
	}
	_ = tag
}

func TestPublisherConfirms(t *testing.T) {
	b, srv := newTestBroker(t)
	defer b.Close()
	c := dialTest(t, srv)
	c.openChannel(1)
	c.declareQueue(1, "confirm.queue")
	// Publishes before confirm.select are not numbered.
	c.publish(1, "", "confirm.queue", []byte("unconfirmed"))
	c.publish(1, "", "confirm.queue", []byte("unconfirmed"))
	c.sendMethod(1, amqp.ClassConfirm, amqp.ConfirmSelect, func(w *amqp.Writer) { w.U8(0) })
	classID, methodID, _ := c.readMethod(1)
	if classID != amqp.ClassConfirm || methodID != amqp.ConfirmSelectOk {
		t.Fatalf("expected confirm.select-ok, got %d.%d", classID, methodID)
	}
	c.publish(1, "", "confirm.queue", []byte("confirmed"))
	classID, methodID, r := c.readMethod(1)
	if classID != amqp.ClassBasic || methodID != amqp.BasicAck {
		t.Fatalf("expected confirm ack, got %d.%d", classID, methodID)
	}
	if tag := r.U64(); tag != 1 {
		t.Fatalf("unexpected confirm tag %d", tag)
	}
}

func TestMandatoryReturn(t *testing.T) {
	b, srv := newTestBroker(t)
	defer b.Close()
	c := dialTest(t, srv)
	c.openChannel(1)
	c.sendMethod(1, amqp.ClassBasic, amqp.BasicPublish, func(w *amqp.Writer) {
		w.U16(0)
		w.ShortStr("")
		w.ShortStr("does.not.exist")
		w.U8(1) // mandatory
	})
	body := []byte("returned")
	header := amqp.EncodeFrame(amqp.FrameHeader, 1, amqp.EncodeContentHeader(&model.Message{}, uint64(len(body))))
	if _, err := c.conn.Write(header); err != nil {
		t.Fatal(err)
	}
	if _, err := c.conn.Write(amqp.EncodeFrame(amqp.FrameBody, 1, body)); err != nil {
		t.Fatal(err)
	}
	classID, methodID, r := c.readMethod(1)
	if classID != amqp.ClassBasic || methodID != amqp.BasicReturn {
		t.Fatalf("expected basic.return, got %d.%d", classID, methodID)
	}
	code := r.U16()
	if code != amqp.ReplyNoRoute {
		t.Fatalf("reply code=%d", code)
	}
	msg := c.readContent()
	if string(msg.Body) != "returned" {
		t.Fatalf("body=%q", msg.Body)
	}
}

func TestTransactions(t *testing.T) {
	b, srv := newTestBroker(t)
	defer b.Close()
	c := dialTest(t, srv)
	c.openChannel(1)
	c.declareQueue(1, "tx.queue")
	c.sendMethod(1, amqp.ClassTx, amqp.TxSelect, nil)
	classID, methodID, _ := c.readMethod(1)
	if classID != amqp.ClassTx || methodID != amqp.TxSelectOk {
		t.Fatalf("expected tx.select-ok, got %d.%d", classID, methodID)
	}
	c.publish(1, "", "tx.queue", []byte("rolled back"))
	c.sendMethod(1, amqp.ClassTx, amqp.TxRollback, nil)
	c.readMethod(1)
	if _, _, ok := c.get(1, "tx.queue", true); ok {
		t.Fatal("rolled back message was delivered")
	}
	c.publish(1, "", "tx.queue", []byte("committed"))
	c.sendMethod(1, amqp.ClassTx, amqp.TxCommit, nil)
	c.readMethod(1)
	_, msg, ok := c.get(1, "tx.queue", true)
	if !ok || string(msg.Body) != "committed" {
		t.Fatalf("commit failed: ok=%v msg=%#v", ok, msg)
	}
}
