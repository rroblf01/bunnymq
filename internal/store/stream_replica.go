package store

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
)

// A replicated stream's log is written by its Raft group's state machine, one
// entry at a time and the same way on every member, so that every member
// numbers the messages alike: the chunks an entry makes, and where segments
// roll, depend only on the log's state and the entry. The writer goroutine
// of a single-node stream is not used.
//
// Every chunk an entry writes ends with the entry's Raft index (flag bit 3),
// with the top bit set while more chunks of the same entry follow. A member
// that restarts replays its Raft log from its last snapshot and skips the
// entries its stream log already holds; an entry cut short by a crash is
// removed from the log first, so it is applied whole.

// raftMore marks, in a chunk's Raft trailer, that more chunks of the entry follow.
const raftMore = 1 << 63

func appendRaftTrailer(c *streamChunk, b []byte) []byte {
	if !c.hasRaft {
		return b
	}
	v := c.ridx
	if c.more {
		v |= raftMore
	}
	return binary.BigEndian.AppendUint64(b, v)
}

// StreamItem is a message of a replicated batch.
type StreamItem struct {
	Message *model.Message
	Filter  string
	Ref     string // the publisher reference, for deduplication
	Seq     uint64
}

// Outcomes of an item in ApplyBatch.
const (
	ItemStored   byte = 0
	ItemDup      byte = 1 // not above its publisher's last sequence
	ItemRejected byte = 2 // too large for a record
)

// Dir returns the log's directory.
func (l *StreamLog) Dir() string { return l.dir }

// LastRaftIndex returns the index of the last Raft entry the log holds.
func (l *StreamLog) LastRaftIndex() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.raftIdx
}

// ApplyBatch writes the messages of Raft entry index as chunks, stamped
// with now, and returns what became of each. An entry the log already holds
// is skipped (nil, nil). It does not wait for the disk.
func (l *StreamLog) ApplyBatch(index uint64, now time.Time, items []StreamItem) ([]byte, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if index <= l.raftIdx {
		return nil, nil
	}
	if err := l.usableLocked(); err != nil {
		return nil, err
	}
	out := make([]byte, len(items))
	var pending []pendingMessage
	for i, it := range items {
		payload := appendPayload(make([]byte, 0, payloadSizeHint(it.Message)), model.Entry{Message: it.Message})
		if len(payload) > maxRecordLen {
			out[i] = ItemRejected
			continue
		}
		if it.Ref != "" {
			if last, ok := l.writers[it.Ref]; ok && it.Seq <= last {
				out[i] = ItemDup
				continue
			}
			l.writers[it.Ref] = it.Seq
		}
		pending = append(pending, pendingMessage{payload: payload, filter: it.Filter, ref: it.Ref, seq: it.Seq})
	}
	if len(pending) == 0 {
		return out, l.markAppliedLocked(index, now)
	}
	for len(pending) > 0 {
		limit := l.segmentLimitLocked()
		if l.active == nil || l.segs[len(l.segs)-1].size >= limit {
			if err := l.rollLocked(now); err != nil {
				l.err = err
				return nil, err
			}
		}
		seg := l.segs[len(l.segs)-1]
		room := limit - seg.size - chunkHeaderLen - int64(l.filterBytesLocked()) - 8
		n, size := 1, int64(4+len(pending[0].payload))
		for n < len(pending) {
			next := int64(4 + len(pending[n].payload))
			if size+next > room || size+next > chunkTarget {
				break
			}
			size += next
			n++
		}
		c := streamChunk{first: l.next, count: uint32(n), timestamp: now.UnixMilli(), pos: seg.size,
			hasRaft: true, ridx: index, more: n < len(pending)}
		var buf []byte
		var pooled = getChunkBuf()
		buf = l.encodeChunk(&c, pending[:n], pooled)
		err := l.writeChunkLocked(seg, c, buf)
		putChunkBuf(pooled)
		if err != nil {
			return nil, err
		}
		pending = pending[n:]
	}
	return out, nil
}

// markAppliedLocked records an entry that wrote no message, with a tracking
// chunk when there is nothing else to carry its index.
func (l *StreamLog) markAppliedLocked(index uint64, now time.Time) error {
	l.raftIdx = index
	return nil
}

// StoreOffsetAt applies a Raft entry storing a consumer's offset under a
// reference, in a tracking chunk (which uses up an offset).
func (l *StreamLog) StoreOffsetAt(index uint64, now time.Time, ref string, offset uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if index <= l.raftIdx {
		return nil
	}
	if err := l.usableLocked(); err != nil {
		return err
	}
	limit := l.segmentLimitLocked()
	if l.active == nil || l.segs[len(l.segs)-1].size >= limit {
		if err := l.rollLocked(now); err != nil {
			l.err = err
			return err
		}
	}
	seg := l.segs[len(l.segs)-1]
	l.offsets[ref] = offset
	c := streamChunk{first: l.next, count: 1, timestamp: now.UnixMilli(), pos: seg.size, tracking: true, hasRaft: true, ridx: index}
	buf := encodeChunkData(&c, nil, encodeTracking([]trackEntry{{kind: 'O', ref: ref, value: offset}}))
	return l.writeChunkLocked(seg, c, buf)
}

// writeChunkLocked appends an encoded chunk to the active segment and
// publishes it to readers.
func (l *StreamLog) writeChunkLocked(seg *streamSegment, c streamChunk, buf []byte) error {
	if _, err := l.active.Write(buf); err != nil {
		l.err = err
		return err
	}
	c.size = int64(len(buf))
	seg.chunks = append(seg.chunks, c)
	seg.size += c.size
	seg.messages += c.messages()
	l.bytes += c.size
	l.messages += c.messages()
	l.next = c.first + uint64(c.count)
	if c.hasRaft && !c.more {
		l.raftIdx = c.ridx
	}
	close(l.committed)
	l.committed = make(chan struct{})
	return nil
}

// Sync flushes the log to disk. A snapshot of the Raft group is only taken
// once the log it covers is synced.
func (l *StreamLog) Sync() error {
	l.mu.Lock()
	f := l.active
	paths := make([]string, 0, len(l.segs))
	for _, seg := range l.segs {
		paths = append(paths, seg.path)
	}
	l.mu.Unlock()
	// Segments that rolled were not synced as they were written.
	for _, p := range paths {
		if err := syncFile(p); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if f != nil {
		if err := f.Sync(); err != nil {
			return err
		}
	}
	if d, err := os.Open(l.dir); err == nil {
		_ = d.Sync()
		d.Close()
	}
	return nil
}

func syncFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

// dropIncomplete removes the chunks of an entry whose chunks were not all
// written before a crash, so that replaying the entry does not repeat them.
func (l *StreamLog) dropIncomplete() error {
	type at struct{ si, ci int }
	var all []at
	for i, seg := range l.segs {
		for j := range seg.chunks {
			all = append(all, at{i, j})
		}
	}
	chunk := func(p at) streamChunk { return l.segs[p.si].chunks[p.ci] }
	// The last chunk that carries a Raft index decides.
	k := len(all) - 1
	for k >= 0 && !chunk(all[k]).hasRaft {
		k--
	}
	if k < 0 {
		return nil
	}
	last := chunk(all[k])
	if !last.more {
		l.raftIdx = last.ridx
		return nil
	}
	// Back to the entry's first chunk, over the tracking chunk a segment
	// rolled in the middle of it opened with, which carries no index.
	start := k
	for p := k - 1; p >= 0; p-- {
		c := chunk(all[p])
		if !c.hasRaft {
			continue
		}
		if c.ridx != last.ridx {
			break
		}
		start = p
	}
	return l.truncateAt(all[start].si, all[start].ci)
}

// truncateAt removes chunk ci of segment si and everything after it.
func (l *StreamLog) truncateAt(si, ci int) error {
	if l.active != nil {
		l.active.Close()
		l.active = nil
	}
	for _, seg := range l.segs[si+1:] {
		if err := os.Remove(seg.path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		l.bytes -= seg.size
		l.messages -= seg.messages
	}
	seg := l.segs[si]
	cut := seg.chunks[ci].pos
	if err := os.Truncate(seg.path, cut); err != nil {
		return err
	}
	for _, c := range seg.chunks[ci:] {
		l.bytes -= c.size
		l.messages -= c.messages()
	}
	seg.chunks = seg.chunks[:ci]
	seg.size = cut
	seg.messages = 0
	for _, c := range seg.chunks {
		seg.messages += c.messages()
	}
	l.segs = l.segs[:si+1]
	l.next = seg.first
	if n := len(seg.chunks); n > 0 {
		c := seg.chunks[n-1]
		l.next = c.first + uint64(c.count)
	}
	f, err := os.OpenFile(seg.path, os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Seek(cut, io.SeekStart); err != nil {
		f.Close()
		return err
	}
	l.active = f
	// The last chunk left decides now.
	l.raftIdx = 0
	for i := len(l.segs) - 1; i >= 0 && l.raftIdx == 0; i-- {
		for j := len(l.segs[i].chunks) - 1; j >= 0; j-- {
			if c := l.segs[i].chunks[j]; c.hasRaft {
				l.raftIdx = c.ridx
				break
			}
		}
	}
	return nil
}

var errNoCheckpointDir = errors.New("store: checkpoint directory missing")

// CheckpointFile is a segment in a checkpoint of a stream log.
type CheckpointFile struct {
	Name string `json:"name"`
	Size int64  `json:"size"`
}

// Checkpoint is the state of a stream log at a Raft index: its segments,
// hard-linked into a directory (so it costs no disk until retention drops a
// segment a checkpoint still links), each up to the size it had.
type Checkpoint struct {
	Index uint64           `json:"index"`
	Next  uint64           `json:"next"`
	Files []CheckpointFile `json:"files"`
	Dir   string           `json:"-"`
}

// CheckpointDir returns where the checkpoint of a Raft index lives.
func (l *StreamLog) CheckpointDir(index uint64) string {
	return filepath.Join(l.dir, ".checkpoints", fmt.Sprintf("%016x", index))
}

// Checkpoint links the log's segments into the directory of the checkpoint
// of the last applied index, after syncing the log.
func (l *StreamLog) Checkpoint() (*Checkpoint, error) {
	if err := l.Sync(); err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	cp := &Checkpoint{Index: l.raftIdx, Next: l.next}
	cp.Dir = l.CheckpointDir(cp.Index)
	if err := os.MkdirAll(cp.Dir, 0o755); err != nil {
		return nil, err
	}
	for _, seg := range l.segs {
		name := filepath.Base(seg.path)
		dst := filepath.Join(cp.Dir, name)
		_ = os.Remove(dst)
		if err := os.Link(seg.path, dst); err != nil {
			if err := copyFileN(seg.path, dst, seg.size); err != nil {
				return nil, err
			}
		}
		cp.Files = append(cp.Files, CheckpointFile{Name: name, Size: seg.size})
	}
	return cp, nil
}

// DropCheckpointsBefore removes the checkpoints of Raft indexes below index.
func (l *StreamLog) DropCheckpointsBefore(index uint64) {
	root := filepath.Join(l.dir, ".checkpoints")
	ents, err := os.ReadDir(root)
	if err != nil {
		return
	}
	keep := fmt.Sprintf("%016x", index)
	for _, e := range ents {
		if e.Name() < keep {
			_ = os.RemoveAll(filepath.Join(root, e.Name()))
		}
	}
}

func copyFileN(src, dst string, n int64) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, io.LimitReader(in, n)); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}

// ReplaceFrom replaces the log's contents with the segments of a checkpoint
// in dir (a log that fell too far behind its group's log is brought up to a
// leader's checkpoint). Readers keep their place and carry on.
func (l *StreamLog) ReplaceFrom(dir string, cp *Checkpoint) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrStreamClosed
	}
	l.closeFileLocked()
	old := l.segs
	for _, seg := range old {
		_ = os.Remove(seg.path)
	}
	for _, f := range cp.Files {
		if err := os.Rename(filepath.Join(dir, f.Name), filepath.Join(l.dir, f.Name)); err != nil {
			if err := copyFileN(filepath.Join(dir, f.Name), filepath.Join(l.dir, f.Name), f.Size); err != nil {
				return err
			}
		}
	}
	l.segs, l.next, l.messages, l.bytes, l.raftIdx = nil, 0, 0, 0, 0
	l.offsets, l.writers = map[string]uint64{}, map[string]uint64{}
	if err := l.recover(); err != nil {
		l.err = err
		return err
	}
	close(l.committed)
	l.committed = make(chan struct{})
	return nil
}
