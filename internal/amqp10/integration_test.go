package amqp10

import (
	"bufio"
	"io"
	"net"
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
	b, err := broker.New(broker.Config{DefaultVHost: "/", SyncWrites: false}, st, au)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Close)
	return b, &Server{Broker: b, VHost: "/", Version: "test", MaxFrame: 1 << 20}
}

func dial10(t *testing.T, srv *Server) (net.Conn, *bufio.Reader, *conn) {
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
	if _, err := nc.Write([]byte(ProtocolHeader)); err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(nc)
	reply := make([]byte, 8)
	if _, err := io.ReadFull(br, reply); err != nil {
		t.Fatal(err)
	}
	if string(reply) != ProtocolHeader {
		t.Fatalf("reply header=%q", reply)
	}
	return nc, br, nil
}

func sendOpen(t *testing.T, nc net.Conn) {
	t.Helper()
	frame := encodeFrame(FrameAMQP, 0, perfOpen, []any{
		"test-client", "", uint32(1 << 20), uint16(2047), uint32(0), nil, nil, nil, nil, nil,
	}, nil)
	if _, err := nc.Write(frame); err != nil {
		t.Fatal(err)
	}
}

func readOpen(t *testing.T, br *bufio.Reader) {
	t.Helper()
	f, err := readFrame(br, 1<<20)
	if err != nil || f.Desc != perfOpen {
		t.Fatalf("open: %v %#v", err, f)
	}
}

func begin(t *testing.T, nc net.Conn, br *bufio.Reader, channel uint16) {
	t.Helper()
	frame := encodeFrame(FrameAMQP, channel, perfBegin, []any{
		uint16(0), uint32(0), uint32(2048), uint32(2048), uint32(0xffffffff), nil, nil, nil,
	}, nil)
	if _, err := nc.Write(frame); err != nil {
		t.Fatal(err)
	}
	f, err := readFrame(br, 1<<20)
	if err != nil || f.Desc != perfBegin || f.Channel != channel {
		t.Fatalf("begin: %v %#v", err, f)
	}
}

func TestAMQP10SendReceive(t *testing.T) {
	b, srv := testBroker(t)
	defer b.Close()
	v, _ := b.VHost("/")
	q, qerr := v.DeclareQueue("q10", false, false, false, false, nil, "")
	if qerr != nil {
		t.Fatal(qerr)
	}
	nc, br, _ := dial10(t, srv)
	sendOpen(t, nc)
	readOpen(t, br)
	begin(t, nc, br, 1)

	// Sender link.
	target := described{Desc: uint64(descTarget), Value: []any{"queue://q10"}}
	frame := encodeFrame(FrameAMQP, 1, perfAttach, []any{
		"send-link", uint32(0), false, uint8(0), uint8(0), nil, target, nil, false, uint32(0),
	}, nil)
	if _, err := nc.Write(frame); err != nil {
		t.Fatal(err)
	}
	f, err := readFrame(br, 1<<20)
	if err != nil || f.Desc != perfAttach {
		t.Fatalf("attach sender: %v %#v", err, f)
	}
	f, err = readFrame(br, 1<<20)
	if err != nil || f.Desc != perfFlow {
		t.Fatalf("flow: %v %#v", err, f)
	}

	msg := &model.Message{Body: []byte("hello amqp10"), Properties: model.Properties{ContentType: "text/plain"}}
	payload := encodeMessage(msg)
	transfer := encodeFrame(FrameAMQP, 1, perfTransfer, []any{
		uint32(0), uint32(0), []byte("tag"), uint32(0), false, false, uint8(0), nil, false, false, false,
	}, payload)
	if _, err := nc.Write(transfer); err != nil {
		t.Fatal(err)
	}
	f, err = readFrame(br, 1<<20)
	if err != nil || f.Desc != perfDisposition {
		t.Fatalf("disposition: %v %#v", err, f)
	}
	if ready, _ := q.Depth(); ready != 1 {
		t.Fatalf("queue depth=%d", ready)
	}

	// Receiver link on a second channel.
	begin(t, nc, br, 2)
	source := described{Desc: uint64(descSource), Value: []any{"queue://q10"}}
	frame = encodeFrame(FrameAMQP, 2, perfAttach, []any{
		"recv-link", uint32(0), true, uint8(0), uint8(0), source, nil, nil, false, uint32(0),
	}, nil)
	if _, err := nc.Write(frame); err != nil {
		t.Fatal(err)
	}
	f, err = readFrame(br, 1<<20)
	if err != nil || f.Desc != perfAttach {
		t.Fatalf("attach receiver: %v %#v", err, f)
	}
	if subs := b.Subscriptions("AMQP 1.0"); len(subs) == 0 {
		t.Fatal("AMQP 1.0 link registry is empty")
	}
	flow := encodeFrame(FrameAMQP, 2, perfFlow, []any{
		uint32(0), uint32(2048), uint32(0), uint32(2048), uint32(0), uint32(0), uint32(10), uint32(0), false, false,
	}, nil)
	if _, err := nc.Write(flow); err != nil {
		t.Fatal(err)
	}
	f, err = readFrame(br, 1<<20)
	if err != nil || f.Desc != perfTransfer {
		t.Fatalf("transfer: %v %#v", err, f)
	}
	got := parseMessage(f.Payload)
	if string(got.Body) != "hello amqp10" {
		t.Fatalf("body=%q", got.Body)
	}
	// Accept the delivery.
	deliveryID := asUint(field(f.Fields, 1))
	disp := encodeFrame(FrameAMQP, 2, perfDisposition, []any{
		true, deliveryID, deliveryID, true, described{Desc: uint64(descAccepted), Value: nil}, false,
	}, nil)
	if _, err := nc.Write(disp); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if ready, unacked := q.Depth(); ready != 0 || unacked != 0 {
		t.Fatalf("queue not settled: ready=%d unacked=%d", ready, unacked)
	}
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
