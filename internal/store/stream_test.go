package store

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
)

func streamMsg(i int) *model.Message {
	return &model.Message{RoutingKey: "s", Body: []byte(fmt.Sprintf("m%d", i)),
		Properties: model.Properties{Headers: model.Table{"i": int32(i)}}}
}

func appendSync(t *testing.T, l *StreamLog, i int, filter string) {
	t.Helper()
	done := make(chan struct{})
	if err := l.Append(streamMsg(i), filter, func() { close(done) }); err != nil {
		t.Fatal(err)
	}
	<-done
}

func TestStreamAppendReadRecover(t *testing.T) {
	s, _ := New(t.TempDir())
	l, err := s.OpenStream("/", "s", true, StreamRetention{MaxSegmentBytes: 400})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		appendSync(t, l, i, "")
	}
	first, next, n := l.Bounds()
	if first != 0 || n != 20 || l.Segments() < 2 {
		t.Fatalf("bounds %d %d %d, %d segments", first, next, n, l.Segments())
	}
	// New segments use up one offset each, as in RabbitMQ.
	if want := uint64(20 + l.Segments() - 1); next != want {
		t.Fatalf("next = %d, want %d", next, want)
	}
	read := func(l *StreamLog, from uint64, n int) []string {
		r := l.NewReader(from, nil)
		defer r.Close()
		stop := make(chan struct{})
		var out []string
		for len(out) < n {
			m, err := r.Next(stop)
			if err != nil || m == nil {
				t.Fatalf("next: %v", err)
			}
			out = append(out, string(m.Message.Body))
		}
		return out
	}
	got := read(l, 0, 20)
	if got[0] != "m0" || got[19] != "m19" {
		t.Fatalf("read %v", got)
	}
	l.Close()

	l2, err := s.OpenStream("/", "s", true, StreamRetention{MaxSegmentBytes: 400})
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	if f2, n2, c2 := l2.Bounds(); f2 != first || n2 != next || c2 != 20 {
		t.Fatalf("recovered bounds %d %d %d", f2, n2, c2)
	}
	appendSync(t, l2, 20, "")
	if got := read(l2, l2.LastChunk(), 1); got[0] != "m20" {
		t.Fatalf("last chunk %v", got)
	}
	// A reader waits for new messages.
	r := l2.NewReader(l2.LastChunk()+1, nil)
	defer r.Close()
	go func() {
		time.Sleep(50 * time.Millisecond)
		appendSync(t, l2, 21, "")
	}()
	m, err := r.Next(make(chan struct{}))
	if err != nil || string(m.Message.Body) != "m21" {
		t.Fatalf("waiting reader got %v, %v", m, err)
	}
}

func TestStreamRetentionAndFilter(t *testing.T) {
	s, _ := New(t.TempDir())
	l, err := s.OpenStream("/", "s", false, StreamRetention{MaxSegmentBytes: 300, MaxBytes: 900})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	for i := 0; i < 50; i++ {
		appendSync(t, l, i, "")
	}
	first, _, n := l.Bounds()
	if first == 0 || n >= 50 || l.Segments() > 4 {
		t.Fatalf("retention kept first=%d n=%d segments=%d", first, n, l.Segments())
	}
	// A reader behind retention starts at the first retained message.
	r := l.NewReader(0, nil)
	m, err := r.Next(make(chan struct{}))
	r.Close()
	if err != nil || m.Offset != first {
		t.Fatalf("got %v %v, want offset %d", m, err, first)
	}

	// Chunks without the consumer's filter value are skipped.
	_, next, _ := l.Bounds()
	appendSync(t, l, 100, "blue")
	appendSync(t, l, 101, "red")
	appendSync(t, l, 102, "")
	r = l.NewReader(next, &StreamFilter{Values: []string{"red"}})
	m, _ = r.Next(make(chan struct{}))
	r.Close()
	if string(m.Message.Body) != "m101" {
		t.Fatalf("filter got %s", m.Message.Body)
	}
	r = l.NewReader(next, &StreamFilter{Values: []string{"green"}, MatchUnfiltered: true})
	m, _ = r.Next(make(chan struct{}))
	r.Close()
	if string(m.Message.Body) != "m102" {
		t.Fatalf("match-unfiltered got %s", m.Message.Body)
	}
}

// A burst written as one batch is still split at segment boundaries, so
// retention can drop the oldest part of it.
func TestStreamBurstRollsSegments(t *testing.T) {
	s, _ := New(t.TempDir())
	l, err := s.OpenStream("/", "s", false, StreamRetention{MaxSegmentBytes: 300, MaxBytes: 900})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	var last chan struct{}
	for i := 0; i < 100; i++ {
		last = make(chan struct{})
		done := last
		if err := l.Append(streamMsg(i), "", func() { close(done) }); err != nil {
			t.Fatal(err)
		}
	}
	<-last
	first, next, n := l.Bounds()
	if first == 0 || n >= 100 || next <= 100 {
		t.Fatalf("burst kept first=%d next=%d n=%d segments=%d", first, next, n, l.Segments())
	}
}

func TestStreamTrackingSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	s, _ := New(dir)
	l, err := s.OpenStream("/", "s", false, StreamRetention{MaxSegmentBytes: 300, MaxBytes: 1200})
	if err != nil {
		t.Fatal(err)
	}
	publish := func(l *StreamLog, seq uint64) bool {
		t.Helper()
		done := make(chan struct{})
		dup, err := l.AppendFrom(streamMsg(int(seq)), "", "writer", seq, func() { close(done) })
		if err != nil {
			t.Fatal(err)
		}
		if !dup {
			<-done
		}
		return dup
	}
	for seq := uint64(1); seq <= 5; seq++ {
		publish(l, seq)
	}
	if !publish(l, 3) {
		t.Fatal("a sequence already seen was stored")
	}
	if err := l.StoreOffset("app", 4); err != nil {
		t.Fatal(err)
	}
	_, before, _ := l.Bounds()
	appendSync(t, l, 99, "")
	_, after, _ := l.Bounds()
	if after != before+2 && after != before+3 {
		t.Fatalf("the tracking chunk should use up an offset: %d then %d", before, after)
	}
	// Many more messages: segments roll and retention drops the first
	// ones, the tracking state carries over in each segment's snapshot.
	for i := 0; i < 60; i++ {
		appendSync(t, l, 100+i, "")
	}
	l.Close()

	l, err = s.OpenStream("/", "s", false, StreamRetention{MaxSegmentBytes: 300, MaxBytes: 1200})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if first, _, _ := l.Bounds(); first == 0 {
		t.Fatal("retention kept the first segment")
	}
	if off, ok := l.QueryOffset("app"); !ok || off != 4 {
		t.Fatalf("stored offset %d %v", off, ok)
	}
	if seq := l.WriterSequence("writer"); seq != 5 {
		t.Fatalf("writer sequence %d", seq)
	}
	if !publish(l, 5) || publish(l, 6) {
		t.Fatal("deduplication after a restart")
	}
	// Readers skip tracking chunks.
	r := l.NewReader(0, nil)
	defer r.Close()
	for i := 0; i < 3; i++ {
		m, err := r.Next(make(chan struct{}))
		if err != nil || m.Message == nil {
			t.Fatalf("read %v %v", m, err)
		}
	}
}

// TestStreamCloseWhilePublishing checks that Close returns promptly while
// publishers keep appending and that appends are refused once it started.
// Under real network load the writer could keep committing new messages
// and Close (deleting a stream) never returned; this test does not always
// reproduce that timing, the stream-java client test does.
func TestStreamCloseWhilePublishing(t *testing.T) {
	s, _ := New(t.TempDir())
	defer s.Close()
	l, err := s.OpenStream("/", "busy", true, StreamRetention{})
	if err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	var publishers sync.WaitGroup
	for p := 0; p < 4; p++ {
		publishers.Add(1)
		go func() {
			defer publishers.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				if err := l.Append(streamMsg(i), "", nil); err != nil {
					return // refused once the log is closing
				}
			}
		}()
	}
	time.Sleep(50 * time.Millisecond)
	closed := make(chan error, 1)
	go func() { closed <- l.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		// The final commit only has what was pending when Close started,
		// which takes milliseconds.
		close(stop)
		t.Fatal("Close did not return while publishers kept appending")
	}
	close(stop)
	publishers.Wait()
	if err := l.Append(streamMsg(0), "", nil); err != ErrStreamClosed {
		t.Fatalf("append after close: %v", err)
	}
}

func TestStreamRawMessages(t *testing.T) {
	s, _ := New(t.TempDir())
	l, err := s.OpenStream("/", "raw", false, StreamRetention{})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	raw := []byte{0x00, 0x53, 0x75, 0xa0, 0x02, 'h', 'i'} // data section "hi"
	done := make(chan struct{})
	m := &model.Message{RoutingKey: "raw", AMQP10: &model.AMQP10{Raw: raw, Priority: -1, TTL: -1}}
	if _, err := l.AppendFrom(m, "", "", 0, func() { close(done) }); err != nil {
		t.Fatal(err)
	}
	<-done
	stop := make(chan struct{})
	r := l.NewReader(0, nil)
	r.RawMessages()
	defer r.Close()
	got, err := r.Next(stop)
	if err != nil || got == nil {
		t.Fatalf("next: %v", err)
	}
	if a := got.Message.AMQP10; a == nil || string(a.Raw) != string(raw) || got.Message.RoutingKey != "raw" {
		t.Fatalf("raw reader returned %+v", got.Message)
	}
	if cap(got.Message.AMQP10.Raw) != len(raw) {
		t.Fatal("raw slice must not expose the rest of the chunk")
	}
}
