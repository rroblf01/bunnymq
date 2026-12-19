package store

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
)

func entry(id uint64, body string) model.Entry {
	return model.Entry{
		ID:       id,
		Enqueued: model.StampOf(time.Now()),
		Message: &model.Message{
			Exchange: "amq.topic", RoutingKey: "k",
			Properties: model.Properties{DeliveryMode: 2, Headers: model.Table{"x": "y"}},
			Body:       []byte(body),
		},
	}
}

func newStore(t *testing.T) *Store {
	t.Helper()
	s, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func open(t *testing.T, s *Store, sync bool) (*QueueLog, []model.Entry) {
	t.Helper()
	l, entries, err := s.OpenQueue("/", "q", sync, -1)
	if err != nil {
		t.Fatal(err)
	}
	return l, entries
}

func appendAll(t *testing.T, l *QueueLog, n int, body string) []uint64 {
	t.Helper()
	locs := make([]uint64, 0, n)
	for i := 1; i <= n; i++ {
		loc, err := l.Append(entry(uint64(i), body), nil)
		if err != nil {
			t.Fatal(err)
		}
		locs = append(locs, loc)
	}
	return locs
}

func TestQueueLogRecoveryAndAck(t *testing.T) {
	s := newStore(t)
	l, entries := open(t, s, false)
	if len(entries) != 0 {
		t.Fatalf("expected empty log, got %d", len(entries))
	}
	locs := appendAll(t, l, 3, "body")
	l.Ack(locs[1])
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	l2, entries2 := open(t, s, false)
	defer l2.Close()
	if len(entries2) != 2 || entries2[0].ID != 1 || entries2[1].ID != 3 {
		t.Fatalf("unexpected entries %#v", entries2)
	}
	if string(entries2[0].Message.Body) != "body" || entries2[0].Message.Properties.Headers["x"] != "y" {
		t.Fatalf("message not restored: %#v", entries2[0].Message)
	}
	if entries2[0].Loc != locs[0] || entries2[1].Loc != locs[2] {
		t.Fatalf("locations %x %x, want %x %x", entries2[0].Loc, entries2[1].Loc, locs[0], locs[2])
	}
	// Acknowledging a recovered message works across restarts too.
	l2.Ack(entries2[0].Loc)
	if err := l2.Close(); err != nil {
		t.Fatal(err)
	}
	l3, entries3 := open(t, s, false)
	defer l3.Close()
	if len(entries3) != 1 || entries3[0].ID != 3 {
		t.Fatalf("after second restart %#v", entries3)
	}
}

func TestQueueLogDeletesAcknowledgedSegments(t *testing.T) {
	s := newStore(t)
	l, _ := open(t, s, true)
	body := strings.Repeat("x", 64<<10)
	locs := appendAll(t, l, 400, body) // about 25 MiB: several segments
	if err := l.Sync(); err != nil {
		t.Fatal(err)
	}
	if n := l.Segments(); n < 3 {
		t.Fatalf("segments = %d, want rotation", n)
	}
	for _, loc := range locs[:len(locs)-1] {
		l.Ack(loc)
	}
	if err := l.Sync(); err != nil {
		t.Fatal(err)
	}
	if n := l.Segments(); n != 1 {
		t.Fatalf("segments after acks = %d, want only the active one", n)
	}
	files, _ := filepath.Glob(filepath.Join(l.Dir(), "*.seg"))
	if len(files) != 1 {
		t.Fatalf("files = %v", files)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	_, entries := open(t, s, true)
	if len(entries) != 1 || entries[0].ID != 400 {
		t.Fatalf("recovered %d entries", len(entries))
	}
}

func TestQueueLogGroupCommitCallbacks(t *testing.T) {
	for _, sync := range []bool{true, false} {
		s := newStore(t)
		l, _ := open(t, s, sync)
		var done atomic.Int32
		const n = 500
		for i := 1; i <= n; i++ {
			if _, err := l.Append(entry(uint64(i), "body"), func() { done.Add(1) }); err != nil {
				t.Fatal(err)
			}
		}
		deadline := time.Now().Add(5 * time.Second)
		for done.Load() < n && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if done.Load() != n {
			t.Fatalf("sync=%v: %d of %d callbacks ran", sync, done.Load(), n)
		}
		// Without anyone waiting, data still reaches the disk.
		if _, err := l.Append(entry(n+1, "late"), nil); err != nil {
			t.Fatal(err)
		}
		deadline = time.Now().Add(5 * time.Second)
		for {
			l.mu.Lock()
			flushed := len(l.buf) == 0 && (!sync || l.durable == l.written)
			l.mu.Unlock()
			if flushed {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("sync=%v: idle data never committed", sync)
			}
			time.Sleep(5 * time.Millisecond)
		}
		_ = l.Close()
	}
}

func TestQueueLogTornTail(t *testing.T) {
	s := newStore(t)
	l, _ := open(t, s, true)
	appendAll(t, l, 3, "body")
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	files, _ := filepath.Glob(filepath.Join(l.Dir(), "*.seg"))
	f, err := os.OpenFile(files[len(files)-1], os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.Write([]byte{0x42, 0x4D, 0x51, 0x32, 0, 0, 0, 50, 1, 2}) // half a header
	f.Close()
	l2, entries := open(t, s, true)
	if len(entries) != 3 {
		t.Fatalf("entries = %d", len(entries))
	}
	// New messages after the truncated tail are recovered as well.
	if _, err := l2.Append(entry(4, "after"), nil); err != nil {
		t.Fatal(err)
	}
	if err := l2.Close(); err != nil {
		t.Fatal(err)
	}
	_, entries = open(t, s, true)
	if len(entries) != 4 || string(entries[3].Message.Body) != "after" {
		t.Fatalf("entries after torn tail = %d", len(entries))
	}
}

func TestQueueLogPurgeKeepsUnacked(t *testing.T) {
	s := newStore(t)
	l, _ := open(t, s, false)
	locs := appendAll(t, l, 5, "body")
	l.Purge([]uint64{locs[0], locs[2], locs[3], locs[4]})
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	_, entries := open(t, s, false)
	if len(entries) != 1 || entries[0].ID != 2 {
		t.Fatalf("entries = %#v", entries)
	}
}

func TestLegacyLogIsMigrated(t *testing.T) {
	s := newStore(t)
	var file bytes.Buffer
	record := func(payload []byte) {
		var hdr [12]byte
		binary.BigEndian.PutUint32(hdr[0:4], legacyMagic)
		binary.BigEndian.PutUint32(hdr[4:8], uint32(len(payload)))
		binary.BigEndian.PutUint32(hdr[8:12], crc32.Checksum(payload, crcTable))
		file.Write(hdr[:])
		file.Write(payload)
	}
	for i := uint64(1); i <= 3; i++ {
		record(legacyPayload(t, entry(i, "old")))
	}
	ack := make([]byte, 9)
	ack[0] = 'A'
	binary.BigEndian.PutUint64(ack[1:], 2)
	record(ack)
	legacy := filepath.Join(s.Dir(), "queues", queueDirName("/", "q")+".log")
	if err := os.WriteFile(legacy, file.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}

	l, entries := open(t, s, true)
	if len(entries) != 2 || entries[0].ID != 1 || entries[1].ID != 3 || entries[0].Loc == 0 {
		t.Fatalf("migrated entries %#v", entries)
	}
	if _, err := os.Stat(legacy); !os.IsNotExist(err) {
		t.Fatalf("legacy log still present: %v", err)
	}
	l.Ack(entries[0].Loc)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	_, entries = open(t, s, true)
	if len(entries) != 1 || entries[0].ID != 3 {
		t.Fatalf("after restart %#v", entries)
	}
}

// legacyPayload encodes a message the way releases up to 1.x did.
func legacyPayload(t *testing.T, e model.Entry) []byte {
	t.Helper()
	meta, err := json.Marshal(recordMeta{Exchange: e.Message.Exchange, RoutingKey: e.Message.RoutingKey, Properties: e.Message.Properties})
	if err != nil {
		t.Fatal(err)
	}
	p := []byte{'M'}
	p = binary.BigEndian.AppendUint64(p, e.ID)
	p = binary.BigEndian.AppendUint64(p, uint64(e.Enqueued))
	p = binary.BigEndian.AppendUint64(p, 0)
	p = append(p, 0)
	p = binary.BigEndian.AppendUint32(p, uint32(len(meta)))
	p = append(p, meta...)
	p = binary.BigEndian.AppendUint32(p, uint32(len(e.Message.Body)))
	return append(p, e.Message.Body...)
}

func TestRecordKeepsValueTypes(t *testing.T) {
	ts := time.Unix(1700000000, 0).UTC()
	headers := model.Table{
		"bool": true, "i8": int8(-3), "u8": uint8(3), "i16": int16(-300), "u16": uint16(300),
		"i32": int32(-70000), "u32": uint32(70000), "i64": int64(-1 << 40), "u64": uint64(1 << 40),
		"int": 42, "f32": float32(1.5), "f64": 2.25, "dec": model.Decimal{Scale: 2, Value: 314},
		"str": "text", "bytes": []byte{0, 1, 2}, "time": ts, "void": nil,
		"array": []any{int32(1), "two", model.Table{"three": int64(3)}},
		"table": model.Table{"nested": model.Table{"deep": "yes"}},
		"map":   map[string]any{"k": "v"},
		"x-death": []any{model.Table{"count": int64(2), "reason": "rejected", "queue": "q",
			"routing-keys": []any{"k"}, "time": ts}},
	}
	in := model.Entry{
		ID: 7, Enqueued: 1234567890, Expires: 2234567890, Redelivered: true,
		Message: &model.Message{
			Exchange: "ex", RoutingKey: "rk", Body: []byte("payload"),
			Properties: model.Properties{
				ContentType: "text/plain", ContentEncoding: "gzip", Headers: headers, DeliveryMode: 2,
				Priority: 5, CorrelationID: "c", ReplyTo: "r", Expiration: "60000", MessageID: "m",
				Timestamp: 1700000000, Type: "t", UserID: "u", AppID: "a", ClusterID: "cl",
			},
		},
	}
	rec, err := appendRecord(nil, in)
	if err != nil {
		t.Fatal(err)
	}
	out, ok := decodeMessage(rec[headerLen:])
	if !ok {
		t.Fatal("decode failed")
	}
	if !reflect.DeepEqual(in.Message, out.Message) {
		t.Fatalf("message changed:\n in=%#v\nout=%#v", in.Message, out.Message)
	}
	if out.ID != in.ID || !out.Enqueued.Equal(in.Enqueued) || !out.Expires.Equal(in.Expires) || !out.Redelivered {
		t.Fatalf("entry fields changed: %#v", out)
	}
	// A truncated payload is rejected rather than misread.
	for n := 26; n < len(rec)-headerLen; n += 7 {
		if _, ok := decodeMessage(rec[headerLen : headerLen+n]); ok {
			t.Fatalf("truncated payload of %d bytes decoded", n)
		}
	}
}

func TestDeleteQueue(t *testing.T) {
	s := newStore(t)
	l, _ := open(t, s, true)
	appendAll(t, l, 2, "body")
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteQueue("/", "q"); err != nil {
		t.Fatal(err)
	}
	_, entries := open(t, s, true)
	if len(entries) != 0 {
		t.Fatalf("entries after delete = %d", len(entries))
	}
}

func TestSnapshotRoundTrip(t *testing.T) {
	s := newStore(t)
	in := map[string]any{"name": "test", "n": float64(3)}
	if err := s.SaveJSON("meta.json", in); err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := s.LoadJSON("meta.json", &out); err != nil {
		t.Fatal(err)
	}
	if out["name"] != "test" {
		t.Fatalf("out=%#v", out)
	}
}

func TestReadPagedMessages(t *testing.T) {
	s := newStore(t)
	l, _ := open(t, s, false)
	defer l.Close()
	var locs []uint64
	var bodies []string
	for i := 1; i <= 300; i++ {
		body := strings.Repeat(string(rune('a'+i%26)), 30000+i)
		if i == 150 {
			body = strings.Repeat("B", 3<<20) // larger than a read chunk
		}
		loc, err := l.Append(entry(uint64(i), body), nil)
		if err != nil {
			t.Fatal(err)
		}
		locs = append(locs, loc)
		bodies = append(bodies, body)
		if i == 200 {
			// Some messages on disk, the rest still in the write buffer.
			if err := l.commit(true); err != nil {
				t.Fatal(err)
			}
		}
	}
	if l.Segments() < 2 {
		t.Fatalf("segments = %d, want several", l.Segments())
	}
	// Read everything, then a scattered subset out of order.
	msgs, err := l.Read(locs)
	if err != nil {
		t.Fatal(err)
	}
	for i, m := range msgs {
		if string(m.Body) != bodies[i] || m.Properties.Headers["x"] != "y" {
			t.Fatalf("message %d differs", i+1)
		}
	}
	pick := []int{299, 3, 150 - 1, 200, 201, 0}
	var sub []uint64
	for _, i := range pick {
		sub = append(sub, locs[i])
	}
	msgs, err = l.Read(sub)
	if err != nil {
		t.Fatal(err)
	}
	for j, i := range pick {
		if string(msgs[j].Body) != bodies[i] {
			t.Fatalf("scattered read %d differs", i+1)
		}
	}
}

func TestRecoveryPagesBeyondResident(t *testing.T) {
	s := newStore(t)
	l, _ := open(t, s, true)
	appendAll(t, l, 10, "body")
	if _, err := l.AppendPaged(entry(11, "transient")); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l2, entries, err := s.OpenQueue("/", "q", true, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	if len(entries) != 10 {
		t.Fatalf("entries = %d (transient paging records must not be recovered)", len(entries))
	}
	var locs []uint64
	for i, e := range entries {
		if (i < 4) != (e.Message != nil) || e.Size != 4 {
			t.Fatalf("entry %d: message %v size %d", i, e.Message != nil, e.Size)
		}
		if e.Message == nil {
			locs = append(locs, e.Loc)
		}
	}
	msgs, err := l2.Read(locs)
	if err != nil || len(msgs) != 6 || string(msgs[0].Body) != "body" {
		t.Fatalf("read paged: %v %v", msgs, err)
	}
}

func TestPagingStoreIsTemporary(t *testing.T) {
	dir := t.TempDir()
	s, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	l, err := s.OpenPaging()
	if err != nil {
		t.Fatal(err)
	}
	loc, err := l.AppendPaged(entry(1, "page me"))
	if err != nil {
		t.Fatal(err)
	}
	msgs, err := l.Read([]uint64{loc})
	if err != nil || string(msgs[0].Body) != "page me" {
		t.Fatalf("read = %v, %v", msgs, err)
	}
	l2, err := s.OpenPaging()
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Destroy(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(l.Dir()); !os.IsNotExist(err) {
		t.Fatalf("destroyed paging store still exists: %v", err)
	}
	_ = l2.Close() // left behind, as after a crash
	s.Close()
	s2, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if _, err := os.Stat(filepath.Join(dir, pagingDir)); !os.IsNotExist(err) {
		t.Fatalf("paging directory survived a restart: %v", err)
	}
}

// A full disk must neither confirm unwritten messages nor break the queue
// for good: once there is room again, the buffered records are written,
// their publishers confirmed, and new messages accepted.
func TestQueueLogRecoversFromFullDisk(t *testing.T) {
	s := newStore(t)
	l, _ := open(t, s, false)
	var full atomic.Bool
	real := writeAt
	writeAt = func(f *os.File, b []byte, off int64) (int, error) {
		if full.Load() {
			return 0, syscall.ENOSPC
		}
		return real(f, b, off)
	}
	t.Cleanup(func() { writeAt = real })

	full.Store(true)
	var confirmed atomic.Int32
	if _, err := l.Append(entry(1, "accepted"), func() { confirmed.Add(1) }); err != nil {
		t.Fatal(err)
	}
	if err := l.commit(false); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("commit on a full disk: %v", err)
	}
	if confirmed.Load() != 0 {
		t.Fatal("a message that was not written was confirmed")
	}
	if _, err := l.Append(entry(2, "refused"), nil); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("append on a full disk: %v", err)
	}

	full.Store(false)
	deadline := time.Now().Add(5 * time.Second)
	for confirmed.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if confirmed.Load() != 1 {
		t.Fatal("the buffered message was not confirmed once the disk had room")
	}
	if _, err := l.Append(entry(3, "after"), nil); err != nil {
		t.Fatalf("append after recovery: %v", err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	_, entries := open(t, s, false)
	var bodies []string
	for _, e := range entries {
		bodies = append(bodies, string(e.Message.Body))
	}
	if strings.Join(bodies, ",") != "accepted,after" {
		t.Fatalf("recovered %v", bodies)
	}
}

// TestReadActiveSegmentTail reads, in one call, a rotated segment and then
// the active one, part of which is still unwritten: the bytes of the first
// chunk left in the read buffer must not be taken for the second's records.
func TestReadActiveSegmentTail(t *testing.T) {
	s, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	l, err := s.OpenPaging()
	if err != nil {
		t.Fatal(err)
	}
	defer l.Destroy()
	body := func(i int) string { return fmt.Sprintf("%06d", i) + strings.Repeat("x", 2000) }
	var locs []uint64
	for i := 0; ; i++ {
		loc, err := l.AppendPaged(entry(uint64(i+1), body(i)))
		if err != nil {
			t.Fatal(err)
		}
		locs = append(locs, loc)
		if seg, _ := splitLoc(loc); seg == 2 {
			break // the first record of a new segment
		}
	}
	firstOfSeg2 := len(locs) - 1
	for i := 0; i < 20; i++ {
		loc, _ := l.AppendPaged(entry(uint64(len(locs)+1), body(len(locs))))
		locs = append(locs, loc)
	}
	l.mu.Lock()
	if err := l.writeBufferLocked(); err != nil { // these reach the file
		t.Fatal(err)
	}
	l.mu.Unlock()
	for i := 0; i < 20; i++ { // and these stay buffered
		loc, _ := l.AppendPaged(entry(uint64(len(locs)+1), body(len(locs))))
		locs = append(locs, loc)
	}
	want := []int{0, firstOfSeg2, firstOfSeg2 + 1, len(locs) - 5, len(locs) - 1}
	var read []uint64
	for _, i := range want {
		read = append(read, locs[i])
	}
	msgs, err := l.Read(read)
	if err != nil {
		t.Fatal(err)
	}
	for k, i := range want {
		if string(msgs[k].Body) != body(i) {
			t.Fatalf("message %d read back as %q", i, msgs[k].Body[:6])
		}
	}
}
