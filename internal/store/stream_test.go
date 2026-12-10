package store

import (
	"fmt"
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
