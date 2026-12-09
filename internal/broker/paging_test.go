package broker

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/rroblf01/bunnymq/internal/model"
)

func pagingMessage(i int, persistent bool) *model.Message {
	mode := uint8(1)
	if persistent {
		mode = 2
	}
	return &model.Message{
		RoutingKey: "q",
		Properties: model.Properties{DeliveryMode: mode, Headers: model.Table{"i": int32(i)}},
		Body:       bytes.Repeat([]byte{byte(i)}, 2048),
	}
}

// drain fetches every ready message and checks they come back in order with
// their bodies and headers.
func drain(t *testing.T, q *Queue, want []int) {
	t.Helper()
	for n, i := range want {
		e, _, ok := q.Get(true)
		if !ok {
			t.Fatalf("queue empty after %d of %d messages", n, len(want))
		}
		if e.Message == nil || e.Message.Properties.Headers["i"] != int32(i) || !bytes.Equal(e.Message.Body, pagingMessage(i, false).Body) {
			t.Fatalf("message %d: got %+v", n, e.Message)
		}
	}
	if _, _, ok := q.Get(true); ok {
		t.Fatal("queue has more messages than published")
	}
	info := q.Info()
	if info.Ready != 0 || info.ReadyBytes != 0 || info.ReadyRAM != 0 || info.Paged != 0 || info.PagedBytes != 0 || info.ReadyRAMBytes != 0 {
		t.Fatalf("counters not back to zero: %+v", info)
	}
}

func TestTransientBacklogIsPaged(t *testing.T) {
	b, v := newSemanticsBroker(t)
	q := mustDeclareQueue(t, v, "q", nil)
	const n = 10000 // 20 MB of bodies
	var want []int
	for i := 0; i < n; i++ {
		if _, err := q.Offer(model.Entry{ID: b.NextID(), Message: pagingMessage(i, false)}); err != nil {
			t.Fatal(err)
		}
		want = append(want, i)
	}
	info := q.Info()
	if info.Ready != n || info.Paged == 0 || info.ReadyRAMBytes > pageWindowBytes || info.ReadyRAM+info.Paged != n {
		t.Fatalf("info = %+v, want most messages paged out", info)
	}
	if info.ReadyBytes != int64(n*2048) || info.PagedBytes+info.ReadyRAMBytes != info.ReadyBytes {
		t.Fatalf("byte counters = %+v", info)
	}
	dir := q.log.Dir()
	drain(t, q, want)

	// Deleting the queue removes its temporary paging store.
	if err := v.DeleteQueue("q", false, false); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("paging store left behind: %v", err)
	}
}

func TestPagedDurableQueueRestart(t *testing.T) {
	dir := t.TempDir()
	b := openTestBroker(t, dir)
	v, _ := b.VHost("/")
	q, err := v.DeclareQueue("q", false, true, false, false, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	var persistent []int
	for i := 0; i < 6000; i++ {
		p := i%2 == 0
		if _, err := q.Offer(model.Entry{ID: b.NextID(), Message: pagingMessage(i, p)}); err != nil {
			t.Fatal(err)
		}
		if p {
			persistent = append(persistent, i)
		}
	}
	if q.Info().Paged == 0 {
		t.Fatal("nothing paged out")
	}
	b.Close()

	// Only persistent messages survive, and recovery does not load them all.
	b2 := openTestBroker(t, dir)
	defer b2.Close()
	v2, _ := b2.VHost("/")
	q2, _ := v2.Queue("q")
	info := q2.Info()
	if info.Ready != len(persistent) || info.ReadyRAM != pageWindow || info.Paged != len(persistent)-pageWindow {
		t.Fatalf("recovered %+v", info)
	}
	drain(t, q2, persistent)
}

func TestRequeueWithPagedBacklog(t *testing.T) {
	b, v := newSemanticsBroker(t)
	q := mustDeclareQueue(t, v, "q", nil)
	for i := 0; i < 5000; i++ {
		if _, err := q.Offer(model.Entry{ID: b.NextID(), Message: pagingMessage(i, false)}); err != nil {
			t.Fatal(err)
		}
	}
	// Take three without acknowledging them, then put them back.
	var ids []uint64
	for i := 0; i < 3; i++ {
		e, _, ok := q.Get(false)
		if !ok {
			t.Fatal("empty")
		}
		ids = append(ids, e.ID)
	}
	for i := len(ids) - 1; i >= 0; i-- {
		q.Requeue(nil, ids[i])
	}
	var want []int
	for i := 0; i < 5000; i++ {
		want = append(want, i)
	}
	drain(t, q, want)
}

func TestPurgePagedQueue(t *testing.T) {
	dir := t.TempDir()
	b := openTestBroker(t, dir)
	v, _ := b.VHost("/")
	q, err := v.DeclareQueue("q", false, true, false, false, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5000; i++ {
		if _, err := q.Offer(model.Entry{ID: b.NextID(), Message: pagingMessage(i, true)}); err != nil {
			t.Fatal(err)
		}
	}
	if n := q.Purge(); n != 5000 {
		t.Fatalf("purged %d", n)
	}
	if info := q.Info(); info.Ready != 0 || info.Paged != 0 || info.ReadyBytes != 0 {
		t.Fatalf("after purge %+v", info)
	}
	if err := q.log.Sync(); err != nil {
		t.Fatal(err)
	}
	segs, _ := filepath.Glob(filepath.Join(q.log.Dir(), "*.seg"))
	if len(segs) > 1 {
		t.Fatalf("purged segments kept: %v", segs)
	}
	b.Close()
	b2 := openTestBroker(t, dir)
	defer b2.Close()
	v2, _ := b2.VHost("/")
	q2, _ := v2.Queue("q")
	if info := q2.Info(); info.Ready != 0 {
		t.Fatalf("purged messages recovered: %s", fmt.Sprint(info.Ready))
	}
}

// priorityOrder returns the indexes of messages published with priority
// i%(max+1) (capped at max) in the order a priority queue delivers them.
func priorityOrder(idx []int, levels int) []int {
	var want []int
	for p := levels - 1; p >= 0; p-- {
		for _, i := range idx {
			if i%levels == p {
				want = append(want, i)
			}
		}
	}
	return want
}

func TestPriorityBacklogIsPaged(t *testing.T) {
	dir := t.TempDir()
	b := openTestBroker(t, dir)
	v, _ := b.VHost("/")
	q, err := v.DeclareQueue("q", false, true, false, false, model.Table{"x-max-priority": int32(3)}, "")
	if err != nil {
		t.Fatal(err)
	}
	const n = 8000
	var all, persistent []int
	for i := 0; i < n; i++ {
		p := i%3 != 0
		m := pagingMessage(i, p)
		m.Properties.Priority = uint8(i % 4)
		if _, err := q.Offer(model.Entry{ID: b.NextID(), Message: m}); err != nil {
			t.Fatal(err)
		}
		all = append(all, i)
		if p {
			persistent = append(persistent, i)
		}
	}
	info := q.Info()
	if info.Paged == 0 || info.ReadyRAMBytes > pageWindowBytes || info.ReadyRAM+info.Paged != n {
		t.Fatalf("info = %+v, want most messages paged out", info)
	}
	// Peek at the first messages without draining: the highest priority wins
	// even though its messages were paged out.
	for k, i := range priorityOrder(all, 4)[:10] {
		e, _, ok := q.Get(false)
		if !ok || e.Message.Properties.Headers["i"] != int32(i) {
			t.Fatalf("delivery %d: got %+v, want message %d", k, e.Message, i)
		}
	}
	b.Close()

	// Persistent messages come back in priority order after a restart, with
	// only the window in memory.
	b2 := openTestBroker(t, dir)
	defer b2.Close()
	v2, _ := b2.VHost("/")
	q2, _ := v2.Queue("q")
	if info := q2.Info(); info.Ready != len(persistent) || info.ReadyRAM != pageWindow {
		t.Fatalf("recovered %+v", info)
	}
	drain(t, q2, priorityOrder(persistent, 4))
}
