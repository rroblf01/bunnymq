package broker

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/store"
)

func streamArgs() model.Table { return model.Table{"x-queue-type": "stream"} }

// streamQueueOn returns node i's queue of the stream.
func streamQueueOn(t *testing.T, bs []*Broker, i int, name string) *Queue {
	t.Helper()
	v, _ := bs[i].VHost("/")
	q, ok := v.Queue(name)
	if !ok || q.stream == nil {
		t.Fatalf("n%d has no stream %q", i, name)
	}
	return q
}

// streamContents reads a member's whole log: offset and body of each message.
func streamContents(t *testing.T, q *Queue) []string {
	t.Helper()
	log := q.StreamLog()
	_, next, _ := log.Bounds()
	r := log.NewReader(0, nil)
	defer r.Close()
	stop := make(chan struct{})
	timer := time.AfterFunc(5*time.Second, func() { close(stop) })
	defer timer.Stop()
	var out []string
	for {
		m, err := r.Next(stop)
		if err != nil || m == nil {
			t.Fatalf("reading the stream: %v", err)
		}
		out = append(out, fmt.Sprintf("%d:%s", m.Offset, m.Message.Body))
		if m.Offset+1 >= next {
			return out
		}
		// offsets skip the ones tracking chunks use: stop at the last
		// message instead
		if _, n, _ := log.Bounds(); m.Offset+1 >= n {
			return out
		}
	}
}

func publishStreamMsg(t *testing.T, b *Broker, name, body string) {
	t.Helper()
	publishConfirmed(t, b, name, body)
}

// A stream with replicas on three nodes: publishes through any node are
// written alike on every member, which keeps serving reads when the leader
// is lost.
func TestReplicatedStream(t *testing.T) {
	net, bs := newLinkedCluster(t, 3)
	v0, _ := bs[0].VHost("/")
	if _, err := v0.DeclareQueue("st", false, true, false, false, streamArgs(), ""); err != nil {
		t.Fatal(err)
	}
	for i := range bs {
		q := streamQueueOn(t, bs, i, "st")
		eventually(t, "the stream's member", func() bool { return q.stream.rep != nil && q.stream.rep.member() != nil })
	}
	eventually(t, "a leader", func() bool { return streamQueueOn(t, bs, 0, "st").stream.rep.leaderNode() != "" })

	for i := 0; i < 30; i++ {
		publishStreamMsg(t, bs[i%3], "st", fmt.Sprintf("m%02d", i))
	}
	want := func(n int) []string {
		return streamContents(t, streamQueueOn(t, bs, 0, "st"))[:n]
	}
	for i := range bs {
		q := streamQueueOn(t, bs, i, "st")
		eventually(t, fmt.Sprintf("n%d has 30 messages", i), func() bool {
			_, _, n := q.StreamLog().Bounds()
			return n == 30
		})
	}
	ref := want(30)
	for i := 1; i < 3; i++ {
		got := streamContents(t, streamQueueOn(t, bs, i, "st"))
		if strings.Join(got, ",") != strings.Join(ref, ",") {
			t.Fatalf("n%d reads %v, n0 reads %v", i, got, ref)
		}
	}

	// Lose the leader: the others elect one and carry on.
	leader := streamQueueOn(t, bs, 0, "st").stream.rep.leaderNode()
	net.cut(leader)
	other := 0
	for i := range bs {
		if fmt.Sprintf("rabbit@n%d", i) != leader {
			other = i
			break
		}
	}
	eventually(t, "a new leader", func() bool {
		l := streamQueueOn(t, bs, other, "st").stream.rep.leaderNode()
		return l != "" && l != leader
	})
	for i := 30; i < 40; i++ {
		publishStreamMsg(t, bs[other], "st", fmt.Sprintf("m%02d", i))
	}
	net.heal(leader)
	for i := range bs {
		q := streamQueueOn(t, bs, i, "st")
		eventually(t, fmt.Sprintf("n%d has 40 messages", i), func() bool {
			_, _, n := q.StreamLog().Bounds()
			return n == 40
		})
	}
	ref = streamContents(t, streamQueueOn(t, bs, other, "st"))
	if len(ref) != 40 {
		t.Fatalf("%d messages: %v", len(ref), ref)
	}
	for i := range bs {
		got := streamContents(t, streamQueueOn(t, bs, i, "st"))
		if strings.Join(got, ",") != strings.Join(ref, ",") {
			t.Fatalf("n%d reads %v, want %v", i, got, ref)
		}
	}
}

// A member that falls behind further than the Raft log goes is brought up to
// date from the leader's snapshot, files and all.
func TestReplicatedStreamSnapshotTransfer(t *testing.T) {
	old := streamSnapshotMin
	streamSnapshotMin = 10
	t.Cleanup(func() { streamSnapshotMin = old }) // after the groups stop
	net, bs := newLinkedCluster(t, 3)
	v0, _ := bs[0].VHost("/")
	args := streamArgs()
	args["x-stream-max-segment-size-bytes"] = int64(4096) // many segments
	if _, err := v0.DeclareQueue("st", false, true, false, false, args, ""); err != nil {
		t.Fatal(err)
	}
	for i := range bs {
		q := streamQueueOn(t, bs, i, "st")
		eventually(t, "member", func() bool { return q.stream.rep.member() != nil })
	}
	eventually(t, "leader", func() bool { return streamQueueOn(t, bs, 0, "st").stream.rep.leaderNode() != "" })
	for i := 0; i < 5; i++ {
		publishStreamMsg(t, bs[0], "st", fmt.Sprintf("m%03d", i))
	}
	laggard := 2
	net.cut(fmt.Sprintf("rabbit@n%d", laggard))
	body := strings.Repeat("x", 300)
	const n = 200
	for i := 5; i < n; i++ {
		publishStreamMsg(t, bs[0], "st", fmt.Sprintf("m%03d%s", i, body))
	}
	leaderQ := streamQueueOn(t, bs, 0, "st")
	g := leaderQ.stream.rep.member()
	eventually(t, "a snapshot", func() bool { return g.Status().Snapshot > 0 })
	if leaderQ.StreamLog().Segments() < 4 {
		t.Fatalf("only %d segments", leaderQ.StreamLog().Segments())
	}
	net.heal(fmt.Sprintf("rabbit@n%d", laggard))
	q2 := streamQueueOn(t, bs, laggard, "st")
	eventually(t, "the laggard catches up", func() bool {
		_, _, m := q2.StreamLog().Bounds()
		return m == n
	})
	if st := q2.stream.rep.member().Status(); st.Snapshot == 0 {
		t.Fatalf("it caught up without a snapshot: %+v", st)
	}
	ref, got := streamContents(t, leaderQ), streamContents(t, q2)
	if strings.Join(ref, ",") != strings.Join(got, ",") {
		t.Fatalf("the laggard reads %d messages, the leader %d", len(got), len(ref))
	}
	// It carries on like the others.
	publishStreamMsg(t, bs[1], "st", "last")
	eventually(t, "the last message", func() bool {
		_, _, m := q2.StreamLog().Bounds()
		return m == n+1
	})
	_ = store.ItemStored
}
