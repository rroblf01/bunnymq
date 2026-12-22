package store

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
)

// rentry is a Raft entry of a replicated stream test: a batch, or a stored offset.
type rentry struct {
	index uint64
	items []StreamItem
	ref   string // when set: a stored offset
	off   uint64
}

func replicaLog(t *testing.T, dir string, seg int64) (*Store, *StreamLog) {
	t.Helper()
	s, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	l, err := s.OpenStream("/", "s", false, StreamRetention{MaxSegmentBytes: seg})
	if err != nil {
		t.Fatal(err)
	}
	return s, l
}

var epoch = time.UnixMilli(1_700_000_000_000)

func apply(t *testing.T, l *StreamLog, e rentry) {
	t.Helper()
	now := epoch.Add(time.Duration(e.index) * time.Second)
	var err error
	if e.ref != "" {
		err = l.StoreOffsetAt(e.index, now, e.ref, e.off)
	} else {
		_, err = l.ApplyBatch(e.index, now, e.items)
	}
	if err != nil {
		t.Fatal(err)
	}
}

// workload makes entries of several messages, some from named publishers
// (with repeated sequences), with stored offsets in between.
func workload(n int) []rentry {
	var out []rentry
	seq := uint64(0)
	for i := 1; i <= n; i++ {
		if i%7 == 0 {
			out = append(out, rentry{index: uint64(i), ref: "c", off: uint64(i)})
			continue
		}
		var items []StreamItem
		for j := 0; j < 1+i%5; j++ {
			it := StreamItem{Message: &model.Message{RoutingKey: "s", Body: bytes.Repeat([]byte{byte('a' + i%26)}, 60+i%40)}}
			if i%3 == 0 {
				seq++
				it.Ref, it.Seq = "p", seq
				if j == 0 && i%6 == 0 {
					it.Seq = seq - 1 // a duplicate
				}
			}
			if i%4 == 0 {
				it.Filter = fmt.Sprintf("f%d", i%3)
			}
			items = append(items, it)
		}
		out = append(out, rentry{index: uint64(i), items: items})
	}
	return out
}

func segmentBytes(t *testing.T, l *StreamLog) map[string][]byte {
	t.Helper()
	files, _ := filepath.Glob(filepath.Join(l.dir, "*.stream"))
	out := map[string][]byte{}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		out[filepath.Base(f)] = b
	}
	return out
}

func sameSegments(t *testing.T, a, b map[string][]byte) {
	t.Helper()
	if len(a) != len(b) {
		t.Fatalf("%d segments and %d", len(a), len(b))
	}
	for name, x := range a {
		if !bytes.Equal(x, b[name]) {
			t.Fatalf("segment %s differs: %d and %d bytes", name, len(x), len(b[name]))
		}
	}
}

// Two logs fed the same entries are byte for byte the same, however small
// the segments, even though one of them stopped and reopened on the way.
func TestReplicatedLogsAreIdentical(t *testing.T) {
	work := workload(300)
	da, db := t.TempDir(), t.TempDir()
	_, a := replicaLog(t, da, 700)
	sb, b := replicaLog(t, db, 700)
	for i, e := range work {
		apply(t, a, e)
		apply(t, b, e)
		if i == 150 {
			if err := b.Close(); err != nil {
				t.Fatal(err)
			}
			var err error
			if b, err = sb.OpenStream("/", "s", false, StreamRetention{MaxSegmentBytes: 700}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if a.Segments() < 5 {
		t.Fatalf("only %d segments: the test does not roll", a.Segments())
	}
	sameSegments(t, segmentBytes(t, a), segmentBytes(t, b))
	fa, na, ma := a.Bounds()
	fb, nb, mb := b.Bounds()
	if fa != fb || na != nb || ma != mb {
		t.Fatalf("bounds %d %d %d and %d %d %d", fa, na, ma, fb, nb, mb)
	}
	if a.LastRaftIndex() != 300 || b.LastRaftIndex() != 300 {
		t.Fatalf("raft index %d %d", a.LastRaftIndex(), b.LastRaftIndex())
	}
	if o, ok := a.QueryOffset("c"); !ok || o != 294 {
		t.Fatalf("stored offset %d %v", o, ok)
	}
}

// A restarted log skips the entries it holds when its Raft group replays.
func TestReplicatedReplaySkipsAppliedEntries(t *testing.T) {
	work := workload(120)
	dir := t.TempDir()
	s, l := replicaLog(t, dir, 700)
	for _, e := range work[:100] {
		apply(t, l, e)
	}
	_, next, msgs := l.Bounds()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l, err := s.OpenStream("/", "s", false, StreamRetention{MaxSegmentBytes: 700})
	if err != nil {
		t.Fatal(err)
	}
	if l.LastRaftIndex() != 100 {
		t.Fatalf("raft index %d", l.LastRaftIndex())
	}
	for _, e := range work[:110] { // replay from the snapshot, which was behind
		apply(t, l, e)
	}
	_, n2, m2 := l.Bounds()
	_, ref := replicaLog(t, t.TempDir(), 700)
	for _, e := range work[:110] {
		apply(t, ref, e)
	}
	if next == n2 && msgs == m2 && len(work[100:110]) > 0 {
		t.Fatal("entries after the restart were not applied")
	}
	sameSegments(t, segmentBytes(t, ref), segmentBytes(t, l))
}

// A crash between the chunks of one entry leaves none of them.
func TestReplicatedPartialEntryIsDropped(t *testing.T) {
	// Messages of ~200 bytes in segments of 1000 bytes: an entry of ten
	// messages spans several chunks and segments.
	big := rentry{index: 5}
	for j := 0; j < 10; j++ {
		big.items = append(big.items, StreamItem{Message: &model.Message{RoutingKey: "s", Body: bytes.Repeat([]byte("z"), 200)}})
	}
	prefix := func(l *StreamLog) {
		for i := uint64(1); i <= 4; i++ {
			apply(t, l, rentry{index: i, items: []StreamItem{{Message: &model.Message{RoutingKey: "s", Body: []byte(fmt.Sprintf("m%d", i))}}}})
		}
	}
	_, ref := replicaLog(t, t.TempDir(), 1000)
	prefix(ref)
	_, rnext, _ := ref.Bounds()
	apply(t, ref, big)
	if ref.Segments() < 3 {
		t.Fatalf("the entry makes %d segments", ref.Segments())
	}
	full := segmentBytes(t, ref)

	// Cut the log after each chunk of the entry in turn, as a crash would.
	for cut := 1; cut < 8; cut++ {
		dir := t.TempDir()
		s, l := replicaLog(t, dir, 1000)
		prefix(l)
		apply(t, l, big)
		// Truncate the active segment by a few chunks' worth of bytes, then
		// drop later segments: whatever remains is a prefix of the writes.
		segs := l.segs
		drop := cut % len(segs)
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		for _, seg := range segs[len(segs)-drop:] {
			_ = os.Remove(seg.path)
		}
		last := segs[len(segs)-1-drop]
		if fi, err := os.Stat(last.path); err == nil && fi.Size() > 40 {
			_ = os.Truncate(last.path, fi.Size()-int64(cut))
		}
		l, err := s.OpenStream("/", "s", false, StreamRetention{MaxSegmentBytes: 1000})
		if err != nil {
			t.Fatal(err)
		}
		if got := l.LastRaftIndex(); got != 4 && got != 5 {
			t.Fatalf("cut %d: raft index %d", cut, got)
		}
		if l.LastRaftIndex() == 4 {
			if _, next, _ := l.Bounds(); next != rnext {
				t.Fatalf("cut %d: next offset %d, want %d (the entry was not removed whole)", cut, next, rnext)
			}
		}
		apply(t, l, big) // replay: a no-op when the entry survived whole
		sameSegments(t, full, segmentBytes(t, l))
	}
}

// A checkpoint of one log brings another, empty or behind, to the same state.
func TestReplicatedCheckpointReplace(t *testing.T) {
	work := workload(200)
	da := t.TempDir()
	_, a := replicaLog(t, da, 700)
	for _, e := range work {
		apply(t, a, e)
	}
	cp, err := a.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if cp.Index != 200 || len(cp.Files) != a.Segments() {
		t.Fatalf("checkpoint %+v", cp)
	}
	// The checkpoint's files are the log's, linked: they stay readable after
	// retention deletes the originals.
	a.SetRetention(StreamRetention{MaxSegmentBytes: 700, MaxBytes: 1500})
	_, _, _ = a.Bounds()

	// Another node got the files in a directory of its own.
	in := t.TempDir()
	for _, f := range cp.Files {
		b, err := os.ReadFile(filepath.Join(cp.Dir, f.Name))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(in, f.Name), b[:f.Size], 0o644); err != nil {
			t.Fatal(err)
		}
	}
	_, b := replicaLog(t, t.TempDir(), 700)
	for _, e := range work[:20] { // it was behind
		apply(t, b, e)
	}
	if err := b.ReplaceFrom(in, cp); err != nil {
		t.Fatal(err)
	}
	if b.LastRaftIndex() != 200 {
		t.Fatalf("raft index %d", b.LastRaftIndex())
	}
	if o, ok := b.QueryOffset("c"); !ok || o != 196 {
		t.Fatalf("stored offset %d %v", o, ok)
	}
	// It carries on exactly as the first does.
	more := workload(230)[200:]
	_, ref := replicaLog(t, t.TempDir(), 700)
	for _, e := range work {
		apply(t, ref, e)
	}
	for _, e := range more {
		apply(t, b, e)
		apply(t, ref, e)
	}
	sameSegments(t, segmentBytes(t, ref), segmentBytes(t, b))
}
