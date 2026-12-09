package amqp10

import (
	"bufio"
	"bytes"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/store"
)

func testBroker(t *testing.T) (*broker.Broker, *Server) {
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
	b, err := broker.New(broker.Config{DefaultVHost: "/", SyncWrites: false, NodeName: "rabbit@test"}, st, au)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Close)
	return b, &Server{Broker: b, VHost: "/", Version: "test", MaxFrame: 1 << 20, AnonymousUser: "guest", AnonymousPass: "guest"}
}

// client is a minimal AMQP 1.0 client for tests.
type client struct {
	t  *testing.T
	nc net.Conn
	br *bufio.Reader
}

func dial10(t *testing.T, srv *Server, maxFrame uint32) *client {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		nc, err := ln.Accept()
		if err != nil {
			return
		}
		srv.Serve(nc, bufio.NewReader(nc))
	}()
	nc, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { nc.Close() })
	_ = nc.SetDeadline(time.Now().Add(5 * time.Second))
	c := &client{t: t, nc: nc, br: bufio.NewReader(nc)}
	c.write([]byte(SASLHeader))
	c.expectHeader(SASLHeader)
	if f := c.read(); f.Desc != perfSASLMechanisms {
		t.Fatalf("mechanisms: %#v", f)
	}
	c.frame(FrameSASL, 0, perfSASLInit, []any{symbol("PLAIN"), []byte("\x00guest\x00guest")}, nil)
	if f := c.read(); f.Desc != perfSASLOutcome || asUint(field(f.Fields, 0)) != 0 {
		t.Fatalf("outcome: %#v", f)
	}
	c.write([]byte(ProtocolHeader))
	c.expectHeader(ProtocolHeader)
	c.frame(FrameAMQP, 0, perfOpen, []any{"test-client", "vhost:/", maxFrame, uint16(10), uint32(0)}, nil)
	if f := c.read(); f.Desc != perfOpen {
		t.Fatalf("open: %#v", f)
	}
	return c
}

func (c *client) write(b []byte) {
	if _, err := c.nc.Write(b); err != nil {
		c.t.Fatal(err)
	}
}

func (c *client) expectHeader(h string) {
	reply := make([]byte, 8)
	if _, err := io.ReadFull(c.br, reply); err != nil || string(reply) != h {
		c.t.Fatalf("header=%q err=%v", reply, err)
	}
}

func (c *client) frame(typ byte, ch uint16, desc uint64, fields []any, payload []byte) {
	c.write(encodeFrame(typ, ch, desc, fields, payload))
}

func (c *client) read() *frame {
	c.t.Helper()
	for {
		f, err := readFrame(c.br, 1<<20)
		if err != nil {
			c.t.Fatalf("read: %v", err)
		}
		if !f.Empty {
			return f
		}
	}
}

// expect reads the next frame and checks its performative.
func (c *client) expect(desc uint64) *frame {
	c.t.Helper()
	f := c.read()
	if f.Desc != desc {
		c.t.Fatalf("got performative %#x, want %#x: %#v", f.Desc, desc, f.Fields)
	}
	return f
}

func (c *client) begin(ch uint16) {
	c.frame(FrameAMQP, ch, perfBegin, []any{nil, uint32(0), uint32(2048), uint32(2048)}, nil)
	c.expect(perfBegin)
}

func target(addr any) described { return described{Desc: uint64(descTarget), Value: []any{addr}} }
func source(addr any) described { return described{Desc: uint64(descSource), Value: []any{addr}} }

// attachSender attaches a link the client publishes on and returns the
// server's attach.
func (c *client) attachSender(ch uint16, handle uint32, addr any) *frame {
	var tgt any
	if addr != nil {
		tgt = target(addr)
	}
	c.frame(FrameAMQP, ch, perfAttach, []any{"s" + formatHandle(handle), handle, false, uint8(0), uint8(0), source("src"), tgt, nil, false, uint32(0)}, nil)
	return c.expect(perfAttach)
}

func (c *client) attachReceiver(ch uint16, handle uint32, addr string, credit uint32) *frame {
	c.frame(FrameAMQP, ch, perfAttach, []any{"r" + formatHandle(handle), handle, true, uint8(0), uint8(0), source(addr), target("dst")}, nil)
	f := c.expect(perfAttach)
	if credit > 0 && describedField(field(f.Fields, 5), 0) != nil {
		c.frame(FrameAMQP, ch, perfFlow, []any{uint32(0), uint32(2048), uint32(0), uint32(2048), handle, uint32(0), credit}, nil)
	}
	return f
}

func formatHandle(h uint32) string { return string(rune('0' + h)) }

// message encodes a simple AMQP 1.0 message.
func message(body string, props []any, extra ...any) []byte {
	e := &encoder{}
	e.value(described{Desc: uint64(secHeader), Value: []any{true}})
	if props != nil {
		e.value(described{Desc: uint64(secProperties), Value: props})
	}
	for _, x := range extra {
		e.value(x)
	}
	e.value(described{Desc: uint64(secData), Value: []byte(body)})
	return e.b
}

func (c *client) transfer(ch uint16, handle, id uint32, settled bool, payload []byte) {
	c.frame(FrameAMQP, ch, perfTransfer, []any{handle, id, []byte{byte(id)}, uint32(0), settled, false}, payload)
}

// outcome returns the descriptor and error of a disposition.
func outcome(f *frame) (uint64, string, string) {
	d, _ := field(f.Fields, 4).(described)
	code := asUlong(d.Desc)
	if code == descRejected {
		e, _ := field(asList(d.Value), 0).(described)
		l := asList(e.Value)
		return code, asString(field(l, 0)), asString(field(l, 1))
	}
	return code, "", ""
}

func TestAMQP10SendReceive(t *testing.T) {
	b, srv := testBroker(t)
	v, _ := b.VHost("/")
	q, qerr := v.DeclareQueue("q10", false, true, false, false, nil, "")
	if qerr != nil {
		t.Fatal(qerr)
	}
	c := dial10(t, srv, 1<<20)
	c.begin(1)
	c.attachSender(1, 0, "/queues/q10")
	if f := c.expect(perfFlow); asUint(field(f.Fields, 6)) != maxLinkCredit {
		t.Fatalf("credit=%v", field(f.Fields, 6))
	}
	c.transfer(1, 0, 0, false, message("hello amqp10", []any{"mid", nil, nil, "subj"},
		described{Desc: uint64(secAppProps), Value: map[string]any{"k": int64(1)}}))
	if code, _, _ := outcome(c.expect(perfDisposition)); code != descAccepted {
		t.Fatalf("outcome %#x", code)
	}
	if ready, _ := q.Depth(); ready != 1 {
		t.Fatalf("queue depth=%d", ready)
	}

	// Receive on a second session.
	c.begin(2)
	c.attachReceiver(2, 0, "/queues/q10", 10)
	if subs := b.Subscriptions("AMQP 1.0"); len(subs) == 0 {
		t.Fatal("AMQP 1.0 link registry is empty")
	}
	f := c.expect(perfTransfer)
	got, _, err := parseMessage(f.Payload)
	if err != nil || string(got.Body) != "hello amqp10" || got.Properties.MessageID != "mid" || got.Properties.Headers["k"] != int64(1) {
		t.Fatalf("message %+v %v", got, err)
	}
	sections, _ := splitSections(f.Payload)
	if sections[0].code != secHeader || sections[1].code != secMessageAnn {
		t.Fatalf("sections %+v", sections)
	}
	ann := asMap(sections[1].value)
	if ann["x-routing-key"] != "q10" || ann["x-exchange"] != "" {
		t.Fatalf("annotations %v", ann)
	}
	header := asList(sections[0].value)
	if field(header, 3) != true {
		t.Fatalf("first-acquirer %v", header)
	}
	// Release it: it comes back to the same link.
	id := asUint(field(f.Fields, 1))
	c.frame(FrameAMQP, 2, perfDisposition, []any{true, id, id, true, described{Desc: uint64(descReleased), Value: []any{}}}, nil)
	f = c.expect(perfTransfer)
	sections, _ = splitSections(f.Payload)
	if header := asList(sections[0].value); field(header, 3) == true {
		t.Fatalf("first-acquirer after release %v", header)
	}
	id = asUint(field(f.Fields, 1))
	c.frame(FrameAMQP, 2, perfDisposition, []any{true, id, id, true, described{Desc: uint64(descAccepted), Value: []any{}}}, nil)
	waitFor(t, func() bool { r, u := q.Depth(); return r == 0 && u == 0 })
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	for i := 0; i < 200; i++ {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not reached")
}

func TestAMQP10Outcomes(t *testing.T) {
	b, srv := testBroker(t)
	v, _ := b.VHost("/")
	if _, err := v.DeclareQueue("full", false, true, false, false, model.Table{"x-max-length": int64(1), "x-overflow": "reject-publish"}, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := v.DeclareExchange("x", "direct", false, true, false, false, nil); err != nil {
		t.Fatal(err)
	}
	c := dial10(t, srv, 1<<20)
	c.begin(0)
	c.attachSender(0, 0, "/queues/full")
	c.expect(perfFlow)
	c.transfer(0, 0, 0, false, message("1", nil))
	if code, _, _ := outcome(c.expect(perfDisposition)); code != descAccepted {
		t.Fatalf("first %#x", code)
	}
	c.transfer(0, 0, 1, false, message("2", nil))
	if code, cond, desc := outcome(c.expect(perfDisposition)); code != descRejected || cond != condResourceLimit || desc != "queue 'full' exceeded maximum length" {
		t.Fatalf("full: %#x %s %s", code, cond, desc)
	}
	c.attachSender(0, 1, "/exchanges/x/nobody")
	c.expect(perfFlow)
	c.transfer(0, 1, 2, false, message("3", nil))
	if code, _, _ := outcome(c.expect(perfDisposition)); code != descReleased {
		t.Fatalf("unroutable %#x", code)
	}
	// The anonymous terminus.
	c.attachSender(0, 2, nil)
	c.expect(perfFlow)
	c.transfer(0, 2, 3, false, message("4", nil))
	if _, cond, desc := outcome(c.expect(perfDisposition)); cond != condPreconditionFail || desc != "anonymous terminus requires 'to' address to be set" {
		t.Fatalf("no to: %s %s", cond, desc)
	}
	c.transfer(0, 2, 4, false, message("5", []any{nil, nil, "/exchanges/nope"}))
	if _, cond, desc := outcome(c.expect(perfDisposition)); cond != condNotFound || desc != "no exchange 'nope' in vhost '/'" {
		t.Fatalf("missing exchange: %s %s", cond, desc)
	}
	// Refused attaches: an attach with a null terminus, then a detach.
	f := c.attachSender(0, 3, "/queues/nope")
	if field(f.Fields, 6) != nil {
		t.Fatalf("refused attach target %v", field(f.Fields, 6))
	}
	d := c.expect(perfDetach)
	if e := asList(field(d.Fields, 2).(described).Value); asString(field(e, 0)) != condNotFound || asString(field(e, 1)) != "no queue 'nope' in vhost '/'" {
		t.Fatalf("detach %v", e)
	}
	c.frame(FrameAMQP, 0, perfDetach, []any{uint32(3), true}, nil)
	c.attachSender(0, 4, "/exchanges/amq.default")
	d = c.expect(perfDetach)
	if e := asList(field(d.Fields, 2).(described).Value); asString(field(e, 1)) != `Attach refused: {bad_address_string,<<"/exchanges/amq.default">>}` {
		t.Fatalf("detach %q", asString(field(e, 1)))
	}
	c.frame(FrameAMQP, 0, perfDetach, []any{uint32(4), true}, nil)
	c.attachReceiver(0, 5, "/exchange/amq.direct/k", 0)
	d = c.expect(perfDetach)
	want := "Attach refused: {amqp_address_v1_not_permitted,\n                    {utf8,<<\"/exchange/amq.direct\"...>>}}"
	if e := asList(field(d.Fields, 2).(described).Value); asString(field(e, 1)) != want {
		t.Fatalf("detach %q", asString(field(e, 1)))
	}
}

// mgmt sends one management request on the link pair at handles 0 and 1.
func (c *client) mgmt(ch uint16, id uint32, method, path string, body any) (string, any) {
	c.t.Helper()
	e := &encoder{}
	e.value(described{Desc: uint64(secProperties), Value: []any{"req" + formatHandle(id), nil, path, method, "$me"}})
	e.value(described{Desc: uint64(secValue), Value: body})
	c.transfer(ch, 0, id, true, e.b)
	for {
		f := c.read()
		if f.Desc == perfFlow {
			continue
		}
		if f.Desc != perfTransfer {
			c.t.Fatalf("got %#x %v", f.Desc, f.Fields)
		}
		secs, err := splitSections(f.Payload)
		if err != nil {
			c.t.Fatal(err)
		}
		var status string
		var value any
		for _, s := range secs {
			switch s.code {
			case secProperties:
				props := asList(s.value)
				status = asString(field(props, 3))
				if field(props, 5) != "req"+formatHandle(id) {
					c.t.Fatalf("correlation %v", field(props, 5))
				}
			case secValue:
				value = s.value
			}
		}
		return status, value
	}
}

func TestAMQP10Management(t *testing.T) {
	b, srv := testBroker(t)
	c := dial10(t, srv, 1<<20)
	c.begin(0)
	paired := map[string]any{"paired": true}
	c.frame(FrameAMQP, 0, perfAttach, []any{"mgmt", uint32(0), false, uint8(1), uint8(0), source("/management"), target("/management"), nil, false, uint32(0), nil, nil, nil, paired}, nil)
	c.expect(perfAttach)
	c.expect(perfFlow)
	c.frame(FrameAMQP, 0, perfAttach, []any{"mgmt", uint32(1), true, uint8(1), uint8(0), source("/management"), target("/management"), nil, false, nil, nil, nil, nil, paired}, nil)
	c.expect(perfAttach)
	c.frame(FrameAMQP, 0, perfFlow, []any{uint32(0), uint32(2048), uint32(0), uint32(2048), uint32(1), uint32(0), uint32(100)}, nil)

	status, body := c.mgmt(0, 1, "PUT", "/queues/q1", map[string]any{"durable": true, "arguments": map[string]any{"x-max-length": int64(10)}})
	m := asMap(body)
	if status != "201" || m["name"] != "q1" || m["type"] != "classic" || asMap(m["arguments"])["x-max-length"] != int64(10) || m["message_count"] != uint64(0) {
		t.Fatalf("declare %s %v", status, body)
	}
	if status, _ := c.mgmt(0, 2, "PUT", "/queues/q1", map[string]any{"durable": true, "arguments": map[string]any{"x-max-length": int64(10)}}); status != "200" {
		t.Fatalf("redeclare %s", status)
	}
	status, body = c.mgmt(0, 3, "PUT", "/queues/q1", map[string]any{"arguments": map[string]any{"x-max-length": int64(20)}})
	if status != "409" || body != "inequivalent arg 'x-max-length' for queue 'q1' in vhost '/': received '20' but current is '10'" {
		t.Fatalf("inequivalent %s %v", status, body)
	}
	if status, body := c.mgmt(0, 4, "GET", "/queues/nope", nil); status != "404" || body != "queue 'nope' in vhost '/' not found" {
		t.Fatalf("get missing %s %v", status, body)
	}
	if status, body := c.mgmt(0, 5, "PUT", "/queues/amq.x", map[string]any{}); status != "403" || body != "queue 'amq.x' in vhost '/' starts with reserved prefix 'amq.'" {
		t.Fatalf("reserved %s %v", status, body)
	}
	if status, _ := c.mgmt(0, 6, "PUT", "/exchanges/x1", map[string]any{"type": "topic"}); status != "204" {
		t.Fatalf("exchange %s", status)
	}
	if status, body := c.mgmt(0, 7, "PUT", "/exchanges/x1", map[string]any{"type": "direct"}); status != "409" || !strings.Contains(asString(body), "inequivalent arg 'type'") {
		t.Fatalf("exchange inequivalent %s %v", status, body)
	}
	if status, _ := c.mgmt(0, 8, "POST", "/bindings", map[string]any{"source": "x1", "destination_queue": "q1", "binding_key": "a.#", "arguments": map[string]any{}}); status != "204" {
		t.Fatalf("bind %s", status)
	}
	status, body = c.mgmt(0, 9, "GET", "/bindings?src=x1&dstq=q1&key=a.%23", nil)
	list := asList(body)
	if status != "200" || len(list) != 1 || asMap(list[0])["location"] != "/bindings/src=x1;dstq=q1;key=a.%23;args=" {
		t.Fatalf("bindings %s %v", status, body)
	}
	if status, _ := c.mgmt(0, 10, "DELETE", "/bindings/src=x1;dstq=q1;key=a.%23;args=", nil); status != "204" {
		t.Fatalf("unbind %s", status)
	}
	if ex, _ := mustVHost(b).Exchange("x1"); len(ex.Bindings()) != 0 {
		t.Fatal("binding not removed")
	}
	if status, body := c.mgmt(0, 11, "DELETE", "/queues/q1", nil); status != "200" || asMap(body)["message_count"] != uint64(0) {
		t.Fatalf("delete %s %v", status, body)
	}
	if _, ok := mustVHost(b).Queue("q1"); ok {
		t.Fatal("queue not deleted")
	}
}

func mustVHost(b *broker.Broker) *broker.VHost { v, _ := b.VHost("/"); return v }

// TestAMQP10Conversion checks the AMQP 0-9-1 view of an AMQP 1.0 message
// and the AMQP 1.0 view of an AMQP 0-9-1 message.
func TestAMQP10Conversion(t *testing.T) {
	b, srv := testBroker(t)
	v := mustVHost(b)
	q, _ := v.DeclareQueue("conv", false, true, false, false, nil, "")
	msg := &model.Message{Body: []byte("from091"), Properties: model.Properties{
		ContentType: "application/json", MessageID: "mid", DeliveryMode: 2, Priority: 2, ReplyTo: "rt",
		Type: "tp", AppID: "app", Timestamp: 1700000000, Headers: model.Table{"h1": "v", "h2": int32(5)},
	}}
	if _, err := v.Publish("", "conv", msg); err != nil {
		t.Fatal(err)
	}
	c := dial10(t, srv, 1<<20)
	c.begin(0)
	c.attachReceiver(0, 0, "/queues/conv", 1)
	f := c.expect(perfTransfer)
	secs, _ := splitSections(f.Payload)
	byCode := map[uint64]any{}
	for _, s := range secs {
		byCode[s.code] = s.value
	}
	props := asList(byCode[secProperties])
	if field(props, 0) != "mid" || field(props, 4) != "/queues/rt" || field(props, 6) != symbol("application/json") ||
		field(props, 9) != timestamp(1700000000000) || field(props, 10) != "app" {
		t.Fatalf("properties %v", props)
	}
	if ann := asMap(byCode[secMessageAnn]); ann["x-basic-type"] != "tp" {
		t.Fatalf("annotations %v", ann)
	}
	if app := asMap(byCode[secAppProps]); app["h1"] != "v" || app["h2"] != int32(5) {
		t.Fatalf("application properties %v", app)
	}
	if h := asList(byCode[secHeader]); field(h, 0) != true || field(h, 1) != uint8(2) {
		t.Fatalf("header %v", h)
	}
	id := asUint(field(f.Fields, 1))
	c.frame(FrameAMQP, 0, perfDisposition, []any{true, id, nil, true, described{Desc: uint64(descAccepted), Value: []any{}}}, nil)
	waitFor(t, func() bool { _, u := q.Depth(); return u == 0 })

	// AMQP 1.0 to AMQP 0-9-1.
	c.attachSender(0, 1, "/queues/conv")
	c.expect(perfFlow)
	c.transfer(0, 1, 0, false, message("from10", []any{"mid10", nil, nil, "sub", "/queues/rt%2F1", "cid10", symbol("text/plain")},
		described{Desc: uint64(secAppProps), Value: map[string]any{"a": "b", "n": int64(7)}}))
	c.expect(perfDisposition)
	e, _, ok := q.Get(true)
	if !ok {
		t.Fatal("no message")
	}
	p := e.Message.Properties
	if string(e.Message.Body) != "from10" || p.MessageID != "mid10" || p.CorrelationID != "cid10" || p.ReplyTo != "rt/1" ||
		p.ContentType != "text/plain" || p.DeliveryMode != 2 || p.Headers["a"] != "b" || p.Headers["n"] != int64(7) {
		t.Fatalf("0-9-1 view %+v body=%q", p, e.Message.Body)
	}
}

// TestAMQP10FrameSplit checks that messages larger than the client's max
// frame size are split into several transfer frames.
func TestAMQP10FrameSplit(t *testing.T) {
	b, srv := testBroker(t)
	v := mustVHost(b)
	v.DeclareQueue("big", false, true, false, false, nil, "")
	body := bytes.Repeat([]byte("x"), 5000)
	if _, err := v.Publish("", "big", &model.Message{Body: body}); err != nil {
		t.Fatal(err)
	}
	c := dial10(t, srv, 512)
	c.begin(0)
	c.attachReceiver(0, 0, "/queues/big", 1)
	var payload []byte
	frames := 0
	for {
		f := c.expect(perfTransfer)
		frames++
		payload = append(payload, f.Payload...)
		if !asBool(field(f.Fields, 5)) {
			break
		}
	}
	got, _, err := parseMessage(payload)
	if err != nil || !bytes.Equal(got.Body, body) || frames < 10 {
		t.Fatalf("frames=%d err=%v len=%d", frames, err, len(got.Body))
	}
}

func TestAMQP10DetachRequeues(t *testing.T) {
	b, srv := testBroker(t)
	v := mustVHost(b)
	q, _ := v.DeclareQueue("dq", false, true, false, false, nil, "")
	for i := 0; i < 3; i++ {
		v.Publish("", "dq", &model.Message{Body: []byte("m")})
	}
	c := dial10(t, srv, 1<<20)
	c.begin(0)
	c.attachReceiver(0, 0, "/queues/dq", 3)
	for i := 0; i < 3; i++ {
		c.expect(perfTransfer)
	}
	if r, u := q.Depth(); r != 0 || u != 3 {
		t.Fatalf("ready=%d unacked=%d", r, u)
	}
	c.frame(FrameAMQP, 0, perfDetach, []any{uint32(0), true}, nil)
	c.expect(perfDetach)
	waitFor(t, func() bool { r, u := q.Depth(); return r == 3 && u == 0 })
}

func TestAMQP10Types(t *testing.T) {
	e := &encoder{}
	e.value(described{Desc: uint64(0x24), Value: []any{"x", uint32(1), true}})
	d := newDecoder(e.b)
	v := d.value()
	if d.err != nil {
		t.Fatal(d.err)
	}
	desc, ok := v.(described)
	if !ok {
		t.Fatalf("not described: %#v", v)
	}
	if asUlong(desc.Desc) != 0x24 {
		t.Fatalf("desc=%v", desc.Desc)
	}
}

// TestAMQP10Persistence checks that a durable AMQP 1.0 message survives a
// restart as published: its bare message and annotations are kept.
func TestAMQP10Persistence(t *testing.T) {
	dir := t.TempDir()
	open := func() (*broker.Broker, *Server) {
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
		return b, &Server{Broker: b, VHost: "/", Version: "test"}
	}
	b, srv := open()
	mustVHost(b).DeclareQueue("pq", false, true, false, false, nil, "")
	c := dial10(t, srv, 1<<20)
	c.begin(0)
	c.attachSender(0, 0, "/queues/pq")
	c.expect(perfFlow)
	ann := described{Desc: uint64(secMessageAnn), Value: orderedMap{{symbol("x-opt-custom"), "kept"}}}
	e := &encoder{}
	e.value(described{Desc: uint64(secHeader), Value: []any{true}})
	e.value(ann)
	e.value(described{Desc: uint64(secProperties), Value: []any{uuid{1, 2, 3}, nil, nil, "subj"}})
	e.value(described{Desc: uint64(secAppProps), Value: map[string]any{"k": "v"}})
	e.value(described{Desc: uint64(secData), Value: []byte("durable body")})
	c.transfer(0, 0, 0, false, e.b)
	if code, _, _ := outcome(c.expect(perfDisposition)); code != descAccepted {
		t.Fatalf("outcome %#x", code)
	}
	c.nc.Close()
	b.Close()

	b2, srv2 := open()
	defer b2.Close()
	c2 := dial10(t, srv2, 1<<20)
	c2.begin(0)
	c2.attachReceiver(0, 0, "/queues/pq", 1)
	f := c2.expect(perfTransfer)
	secs, err := splitSections(f.Payload)
	if err != nil {
		t.Fatal(err)
	}
	byCode := map[uint64]any{}
	for _, s := range secs {
		byCode[s.code] = s.value
	}
	if m := asMap(byCode[secMessageAnn]); m["x-opt-custom"] != "kept" || m["x-routing-key"] != "pq" {
		t.Fatalf("annotations %v", m)
	}
	if p := asList(byCode[secProperties]); field(p, 0) != (uuid{1, 2, 3}) || field(p, 3) != "subj" {
		t.Fatalf("properties %v", p)
	}
	if string(asBytes(byCode[secData])) != "durable body" || asMap(byCode[secAppProps])["k"] != "v" {
		t.Fatalf("body/app props %v %v", byCode[secData], byCode[secAppProps])
	}
}

func asBytes(v any) []byte { b, _ := v.([]byte); return b }
