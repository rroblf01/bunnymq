package raft

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
)

// Storage persists the logs of every Raft group of a node in one shared
// write-ahead log, as Ra does, so many groups cost one fsync per batch:
//
//	<dir>/wal/<seq>.wal    records: entries, hard states, log resets
//	<dir>/snap/<hash>.snap the last snapshot of each group
//
// A WAL segment is deleted once every group that wrote entries to it has a
// snapshot covering them. Each new segment starts with the hard state of
// every group, so older segments are never needed for those.
type Storage struct {
	dir  string
	sync bool

	mu     sync.Mutex
	f      *os.File
	seg    uint64
	size   int64
	buf    []byte
	seq    uint64 // records buffered
	groups map[string]*walGroup
	// loaded names the groups Load found empty: a group that starts there
	// is live from its first Save, so the storage keeps none of its
	// entries in memory.
	loaded map[string]bool
	// dataFrom is, per group, where the last Load found the entry data
	// dropped up to (see replayBytes).
	dataFrom map[string]uint64
	segMax   map[uint64]map[string]uint64 // segment -> group -> max index
	maxSize  int64

	flushMu sync.Mutex
	synced  uint64
	err     error
	reading *walGroup // the group readEntries replays into; flushMu is held
	pos     int64     // offset of the next record in the segment, buffered ones included
}

type walGroup struct {
	hs      HardState
	snap    *Snapshot
	ents    []Entry
	deleted bool
	// resetAt and stash undo, on replay, a log reset whose snapshot was
	// never written (a crash in between).
	resetAt uint64
	stash   []Entry
	// The data of the entries before dataFrom was dropped during replay,
	// which keeps only the last replayBytes of it; kept is the data the
	// entries hold. Runs locate what was dropped.
	dataFrom  uint64
	stashFrom uint64
	kept      int
	// live is set once the group has been loaded: from then on its
	// entries are kept by the running group, not here, and a new Load
	// reads them back from the WAL.
	live bool
	// runs locates the entries after the snapshot in the WAL: each run is
	// a record, holding the entries from first up to the next run's first.
	runs      []entryRun
	stashRuns []entryRun
}

type entryRun struct {
	first uint64
	seg   uint64
	off   int64
}

// addRun records the WAL record at (seg, off) holding entries from first
// on, replacing the runs of the entries it overwrites.
func (g *walGroup) addRun(first, seg uint64, off int64) {
	k := sort.Search(len(g.runs), func(i int) bool { return g.runs[i].first >= first })
	g.runs = append(g.runs[:k], entryRun{first, seg, off})
}

// trimRuns drops the runs holding only entries up to idx.
func (g *walGroup) trimRuns(idx uint64) {
	k := sort.Search(len(g.runs), func(i int) bool { return g.runs[i].first > idx })
	if k > 0 {
		k-- // the run holding idx may hold later entries too
		if k+1 < len(g.runs) && g.runs[k+1].first == idx+1 {
			k++
		}
	}
	g.runs = append([]entryRun(nil), g.runs[k:]...)
}

const (
	recEntries byte = iota + 1
	recHardState
	recReset
	recDelete
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// OpenStorage opens (or creates) a node's Raft storage and replays it.
// With syncWrites false, data is handed to the OS without fsync.
func OpenStorage(dir string, syncWrites bool) (*Storage, error) {
	s := &Storage{dir: dir, sync: syncWrites, groups: map[string]*walGroup{}, loaded: map[string]bool{}, dataFrom: map[string]uint64{}, segMax: map[uint64]map[string]uint64{}, maxSize: 64 << 20}
	for _, d := range []string{"wal", "snap"} {
		if err := os.MkdirAll(filepath.Join(dir, d), 0o755); err != nil {
			return nil, err
		}
	}
	if err := s.loadSnapshots(); err != nil {
		return nil, err
	}
	segs, err := s.segments()
	if err != nil {
		return nil, err
	}
	for i, seg := range segs {
		if err := s.replay(seg, i == len(segs)-1, ""); err != nil {
			return nil, err
		}
	}
	for _, g := range s.groups {
		g.settle()
	}
	next := uint64(1)
	if len(segs) > 0 {
		next = segs[len(segs)-1] + 1
	}
	if err := s.rotate(next); err != nil {
		return nil, err
	}
	s.collect()
	return s, nil
}

func (s *Storage) segPath(seg uint64) string {
	return filepath.Join(s.dir, "wal", fmt.Sprintf("%016x.wal", seg))
}

func (s *Storage) segments() ([]uint64, error) {
	names, err := os.ReadDir(filepath.Join(s.dir, "wal"))
	if err != nil {
		return nil, err
	}
	var segs []uint64
	for _, n := range names {
		var seg uint64
		if _, err := fmt.Sscanf(n.Name(), "%016x.wal", &seg); err == nil && strings.HasSuffix(n.Name(), ".wal") {
			segs = append(segs, seg)
		}
	}
	slices.Sort(segs)
	return segs, nil
}

func (s *Storage) group(id string) *walGroup {
	g := s.groups[id]
	if g == nil {
		g = &walGroup{}
		s.groups[id] = g
	}
	return g
}

// settle ends a replay: it undoes a reset whose snapshot was never written
// and drops the entries the snapshot covers.
func (g *walGroup) settle() {
	if g.resetAt > 0 && (g.snap == nil || g.snap.Index < g.resetAt) {
		if g.dataFrom > 0 && len(g.stash) > 0 {
			g.dataFrom = max(g.dataFrom, g.stash[len(g.stash)-1].Index+1)
		} else {
			g.dataFrom = g.stashFrom
		}
		g.ents = append(g.stash, g.ents...)
		g.runs = append(g.stashRuns, g.runs...)
	}
	g.resetAt, g.stash, g.stashRuns, g.stashFrom = 0, nil, nil, 0
	if g.snap != nil {
		g.ents = trimTo(g.ents, g.snap.Index)
		g.trimRuns(g.snap.Index)
	}
	g.kept = dataSize(g.ents)
}

// replayBytes is how much entry data a group keeps in memory while the WAL
// is replayed: the rest is read back when needed, so restarting with a log
// far larger than memory is possible.
const replayBytes = 1 << 20

// trim drops the data of the oldest entries, membership changes excepted,
// once the group holds more than replayBytes of it.
func (g *walGroup) trim() {
	if g.kept <= replayBytes || len(g.ents) == 0 {
		return
	}
	first := g.ents[0].Index
	for i := int(max(g.dataFrom, first) - first); i < len(g.ents) && g.kept > replayBytes/2; i++ {
		e := &g.ents[i]
		if e.Type != EntryMembership {
			g.kept -= len(e.Data)
			e.Data = nil
		}
		g.dataFrom = e.Index + 1
	}
}

// replay applies a segment's records, or with only set those of that group
// alone; a torn record ends the last segment.
func (s *Storage) replay(seg uint64, last bool, only string) error {
	flag := os.O_RDWR
	if only != "" {
		flag = os.O_RDONLY
	}
	f, err := os.OpenFile(s.segPath(seg), flag, 0)
	if only != "" && errors.Is(err, os.ErrNotExist) {
		return nil // collected: it held only entries a snapshot covers
	}
	if err != nil {
		return err
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 1<<20)
	var off int64
	for {
		var hdr [8]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			if err == io.EOF {
				return nil
			}
			return s.torn(f, seg, off, last, err)
		}
		n := binary.LittleEndian.Uint32(hdr[:4])
		body := make([]byte, n)
		if _, err := io.ReadFull(r, body); err != nil {
			return s.torn(f, seg, off, last, err)
		}
		if crc32.Checksum(body, crcTable) != binary.LittleEndian.Uint32(hdr[4:]) {
			return s.torn(f, seg, off, last, errors.New("checksum mismatch"))
		}
		if err := s.apply(seg, off, body, only); err != nil {
			return fmt.Errorf("raft wal %s: %w", s.segPath(seg), err)
		}
		off += 8 + int64(n)
	}
}

func (s *Storage) torn(f *os.File, seg uint64, off int64, last bool, err error) error {
	if !last {
		return fmt.Errorf("raft wal %s: corrupt record at %d: %v", s.segPath(seg), off, err)
	}
	return f.Truncate(off)
}

func (s *Storage) apply(seg uint64, off int64, body []byte, only string) error {
	d := decoder{b: body}
	typ := d.byte()
	id := d.str()
	if d.err != nil {
		return d.err
	}
	var g *walGroup
	switch {
	case only == "":
		g = s.group(id)
	case id == only:
		g = s.reading
	default:
		return nil
	}
	switch typ {
	case recEntries:
		n := d.uvarint()
		ents := make([]Entry, 0, n)
		for ; n > 0 && d.err == nil; n-- {
			ents = append(ents, Entry{Index: d.uvarint(), Term: d.uvarint(), Type: EntryType(d.byte()), Data: d.bytes()})
		}
		if d.err != nil {
			return d.err
		}
		if len(ents) == 0 {
			return nil
		}
		g.deleted = false
		truncates := len(g.ents) > 0 && ents[0].Index <= g.ents[len(g.ents)-1].Index
		g.ents = appendEntries(g.ents, ents)
		if truncates {
			g.kept = dataSize(g.ents)
			g.dataFrom = min(g.dataFrom, ents[0].Index)
		} else {
			g.kept += dataSize(ents)
		}
		g.trim()
		g.addRun(ents[0].Index, seg, off)
		if only == "" {
			s.noteSeg(seg, id, ents[len(ents)-1].Index)
		}
	case recHardState:
		g.hs = HardState{Term: d.uvarint(), Vote: d.str(), Commit: d.uvarint()}
		g.deleted = false
	case recReset:
		g.resetAt, g.stash, g.ents = d.uvarint(), g.ents, nil
		g.stashFrom, g.dataFrom, g.kept = g.dataFrom, 0, 0
		g.stashRuns, g.runs = g.runs, nil
	case recDelete:
		*g = walGroup{deleted: true}
	default:
		return fmt.Errorf("unknown record type %d", typ)
	}
	return d.err
}

func (s *Storage) noteSeg(seg uint64, id string, idx uint64) {
	m := s.segMax[seg]
	if m == nil {
		m = map[string]uint64{}
		s.segMax[seg] = m
	}
	m[id] = max(m[id], idx)
}

// appendEntries adds entries to a log, replacing those from the first new
// index on.
func appendEntries(log, ents []Entry) []Entry {
	first := ents[0].Index
	k := sort.Search(len(log), func(i int) bool { return log[i].Index >= first })
	return append(log[:k], ents...)
}

func trimTo(ents []Entry, idx uint64) []Entry {
	k := sort.Search(len(ents), func(i int) bool { return ents[i].Index > idx })
	return append([]Entry(nil), ents[k:]...)
}

// Groups lists the groups with state.
func (s *Storage) Groups() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ids []string
	for id, g := range s.groups {
		if !g.deleted {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

// Load returns what a group persisted, to restart it. The storage keeps the
// entries in memory only until then.
func (s *Storage) Load(id string) (HardState, *Snapshot, []Entry, error) {
	s.mu.Lock()
	g := s.groups[id]
	if g == nil || g.deleted {
		s.loaded[id] = true
		s.dataFrom[id] = 0
		s.mu.Unlock()
		return HardState{}, nil, nil, nil
	}
	if !g.live {
		hs, snap, ents := g.hs, g.snap, g.ents
		s.dataFrom[id] = g.dataFrom
		g.ents, g.live, g.kept, g.dataFrom = nil, true, 0, 0
		s.mu.Unlock()
		return hs, snap, ents, nil
	}
	target := s.seq
	s.mu.Unlock()
	ents, err := s.readEntries(id, target)
	if err != nil {
		return HardState{}, nil, nil, fmt.Errorf("reading group %q back from the wal: %w", id, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return g.hs, g.snap, ents, nil
}

// Entries reads a group's entries in [lo, hi) back from the WAL, at most
// maxBytes of data (when positive) but at least one entry, for a running
// group that dropped them from memory.
func (s *Storage) Entries(id string, lo, hi uint64, maxBytes int) ([]Entry, error) {
	s.mu.Lock()
	g := s.groups[id]
	if g == nil || g.deleted {
		s.mu.Unlock()
		return nil, fmt.Errorf("raft wal: no group %q", id)
	}
	k := sort.Search(len(g.runs), func(i int) bool { return g.runs[i].first > lo }) - 1
	if k < 0 {
		s.mu.Unlock()
		return nil, fmt.Errorf("raft wal: entry %d of %q is not in the wal", lo, id)
	}
	runs := slices.Clone(g.runs[k:])
	target := s.seq
	s.mu.Unlock()
	if err := s.flush(target); err != nil {
		return nil, err
	}
	// flushMu keeps segments from being rotated away while they are read.
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	files := map[uint64]*os.File{}
	defer func() {
		for _, f := range files {
			f.Close()
		}
	}()
	var out []Entry
	size := 0
	for i, run := range runs {
		end := hi
		if i+1 < len(runs) {
			end = min(end, runs[i+1].first)
		}
		f := files[run.seg]
		if f == nil {
			var err error
			if f, err = os.Open(s.segPath(run.seg)); err != nil {
				return nil, err
			}
			files[run.seg] = f
		}
		ents, err := readRecordEntries(f, run.off, id)
		if err != nil {
			return nil, fmt.Errorf("raft wal %s at %d: %w", s.segPath(run.seg), run.off, err)
		}
		for _, e := range ents {
			if e.Index < lo || e.Index >= end {
				continue
			}
			size += len(e.Data)
			if len(out) > 0 && maxBytes > 0 && size > maxBytes {
				return out, nil
			}
			out = append(out, e)
		}
		if end >= hi {
			break
		}
	}
	return out, nil
}

// readRecordEntries reads the entries record of group id at off.
func readRecordEntries(f *os.File, off int64, id string) ([]Entry, error) {
	var hdr [8]byte
	if _, err := f.ReadAt(hdr[:], off); err != nil {
		return nil, err
	}
	body := make([]byte, binary.LittleEndian.Uint32(hdr[:4]))
	if _, err := f.ReadAt(body, off+8); err != nil {
		return nil, err
	}
	if crc32.Checksum(body, crcTable) != binary.LittleEndian.Uint32(hdr[4:]) {
		return nil, errors.New("checksum mismatch")
	}
	d := decoder{b: body}
	if d.byte() != recEntries || d.str() != id {
		return nil, errors.New("not the group's entries")
	}
	n := d.uvarint()
	ents := make([]Entry, 0, n)
	for ; n > 0 && d.err == nil; n-- {
		ents = append(ents, Entry{Index: d.uvarint(), Term: d.uvarint(), Type: EntryType(d.byte()), Data: d.bytes()})
	}
	return ents, d.err
}

// readEntries reads a group's entries back from the WAL, once the records
// up to target are written.
func (s *Storage) readEntries(id string, target uint64) ([]Entry, error) {
	if err := s.flush(target); err != nil {
		return nil, err
	}
	// flushMu keeps segments from being rotated away while they are read.
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	s.mu.Lock()
	snap := s.groups[id].snap
	s.mu.Unlock()
	segs, err := s.segments()
	if err != nil {
		return nil, err
	}
	s.reading = &walGroup{snap: snap}
	defer func() { s.reading = nil }()
	for _, seg := range segs {
		if err := s.replay(seg, false, id); err != nil {
			return nil, err
		}
	}
	s.reading.settle()
	s.mu.Lock()
	s.dataFrom[id] = s.reading.dataFrom
	s.mu.Unlock()
	return s.reading.ents, nil
}

// DataFrom returns the index below which the entries the last Load of the
// group returned have no data: the log reads it back with Entries.
func (s *Storage) DataFrom(id string) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dataFrom[id]
}

// Save persists a Ready's hard state, snapshot and entries for a group and
// returns once they are durable. Concurrent saves share one fsync.
func (s *Storage) Save(id string, hs *HardState, snap *Snapshot, ents []Entry) error {
	if snap != nil {
		// The reset is durable before the snapshot is written; replay
		// undoes a reset whose snapshot is missing.
		s.mu.Lock()
		s.record(recReset, id, func(b []byte) []byte { return binary.AppendUvarint(b, snap.Index) })
		target := s.seq
		s.mu.Unlock()
		if err := s.flush(target); err != nil {
			return err
		}
		if err := s.writeSnapshot(id, snap); err != nil {
			return err
		}
	}
	s.mu.Lock()
	g := s.group(id)
	g.deleted = false
	if s.loaded[id] {
		g.live = true
		delete(s.loaded, id)
	}
	if snap != nil {
		g.snap, g.ents, g.runs, g.kept, g.dataFrom = snap, nil, nil, 0, 0
	}
	if len(ents) > 0 {
		if !g.live {
			g.ents = appendEntries(g.ents, ents)
		}
		off := s.record(recEntries, id, func(b []byte) []byte {
			b = binary.AppendUvarint(b, uint64(len(ents)))
			for _, e := range ents {
				b = binary.AppendUvarint(b, e.Index)
				b = binary.AppendUvarint(b, e.Term)
				b = append(b, byte(e.Type))
				b = binary.AppendUvarint(b, uint64(len(e.Data)))
				b = append(b, e.Data...)
			}
			return b
		})
		g.addRun(ents[0].Index, s.seg, off)
		s.noteSeg(s.seg, id, ents[len(ents)-1].Index)
	}
	// A hard state that only moves the commit index need not be synced
	// before the entries are applied: after a crash the index is learned
	// again. It goes out with the next sync.
	lazy := snap == nil && len(ents) == 0 && hs != nil && hs.Term == g.hs.Term && hs.Vote == g.hs.Vote
	if hs != nil {
		g.hs = *hs
		s.record(recHardState, id, func(b []byte) []byte { return appendHardState(b, *hs) })
	}
	target := s.seq
	s.mu.Unlock()
	if lazy {
		return nil
	}
	return s.flush(target)
}

func appendHardState(b []byte, hs HardState) []byte {
	b = binary.AppendUvarint(b, hs.Term)
	b = binary.AppendUvarint(b, uint64(len(hs.Vote)))
	b = append(b, hs.Vote...)
	return binary.AppendUvarint(b, hs.Commit)
}

// record buffers one record and returns its offset in the segment; s.mu is
// held.
func (s *Storage) record(typ byte, id string, payload func([]byte) []byte) int64 {
	start := len(s.buf)
	s.buf = append(s.buf, 0, 0, 0, 0, 0, 0, 0, 0, typ)
	s.buf = binary.AppendUvarint(s.buf, uint64(len(id)))
	s.buf = append(s.buf, id...)
	s.buf = payload(s.buf)
	body := s.buf[start+8:]
	binary.LittleEndian.PutUint32(s.buf[start:], uint32(len(body)))
	binary.LittleEndian.PutUint32(s.buf[start+4:], crc32.Checksum(body, crcTable))
	s.seq++
	off := s.pos
	s.pos += int64(len(s.buf) - start)
	return off
}

// flush writes and syncs the buffered records up to target, unless a
// concurrent flush already did.
func (s *Storage) flush(target uint64) error {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	if s.synced >= target {
		return s.err
	}
	s.mu.Lock()
	buf, seq, f := s.buf, s.seq, s.f
	s.buf = nil
	s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	if _, err := f.Write(buf); err != nil {
		s.err = err
		return err
	}
	if s.sync {
		if err := f.Sync(); err != nil {
			s.err = err
			return err
		}
	}
	s.synced = seq
	s.mu.Lock()
	s.size += int64(len(buf))
	full := s.size >= s.maxSize
	s.mu.Unlock()
	if full {
		return s.rotateLocked()
	}
	return nil
}

// rotateLocked starts a new segment; flushMu is held.
func (s *Storage) rotateLocked() error {
	s.mu.Lock()
	next := s.seg + 1
	s.mu.Unlock()
	if err := s.rotate(next); err != nil {
		s.err = err
		return err
	}
	s.collect()
	return nil
}

// rotate finishes the current segment and opens segment seg, starting it
// with every group's hard state. It holds s.mu throughout, so no record
// lands in a segment other than the one noteSeg recorded.
func (s *Storage) rotate(seg uint64) error {
	f, err := os.OpenFile(s.segPath(seg), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.f != nil {
		if len(s.buf) > 0 {
			if _, err := s.f.Write(s.buf); err != nil {
				f.Close()
				return err
			}
			s.buf = nil
		}
		if err := s.f.Sync(); err != nil {
			f.Close()
			return err
		}
		_ = s.f.Close()
	}
	s.f, s.seg, s.pos = f, seg, 0
	ids := make([]string, 0, len(s.groups))
	for id, g := range s.groups {
		if !g.deleted {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	for _, id := range ids {
		hs := s.groups[id].hs
		s.record(recHardState, id, func(b []byte) []byte { return appendHardState(b, hs) })
	}
	if _, err := f.Write(s.buf); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	s.size = int64(len(s.buf))
	s.buf = nil
	s.synced = s.seq
	syncDir(filepath.Join(s.dir, "wal"))
	return nil
}

// collect deletes the segments no group needs any more.
func (s *Storage) collect() {
	s.mu.Lock()
	var drop []uint64
	segs, _ := s.segments()
	for _, seg := range segs {
		if seg >= s.seg {
			continue
		}
		needed := false
		for id, idx := range s.segMax[seg] {
			g := s.groups[id]
			if g != nil && !g.deleted && (g.snap == nil || g.snap.Index < idx) {
				needed = true
				break
			}
		}
		if needed {
			break // keep order: never delete a segment after a needed one
		}
		drop = append(drop, seg)
	}
	for _, seg := range drop {
		delete(s.segMax, seg)
	}
	s.mu.Unlock()
	for _, seg := range drop {
		_ = os.Remove(s.segPath(seg))
	}
}

// Compact records a group's new local snapshot and frees the WAL segments
// it makes unnecessary.
func (s *Storage) Compact(id string, snap *Snapshot) error {
	if err := s.writeSnapshot(id, snap); err != nil {
		return err
	}
	s.mu.Lock()
	g := s.group(id)
	g.snap = snap
	g.ents = trimTo(g.ents, snap.Index)
	g.trimRuns(snap.Index)
	s.mu.Unlock()
	s.collect()
	return nil
}

// Delete forgets a group, as when its queue is deleted.
func (s *Storage) Delete(id string) error {
	s.mu.Lock()
	s.groups[id] = &walGroup{deleted: true}
	delete(s.loaded, id)
	s.record(recDelete, id, func(b []byte) []byte { return b })
	target := s.seq
	s.mu.Unlock()
	_ = os.Remove(s.snapPath(id))
	s.dropOldSnapshotFiles(id, "")
	if err := s.flush(target); err != nil {
		return err
	}
	s.collect()
	return nil
}

// Close flushes and closes the WAL.
func (s *Storage) Close() error {
	s.mu.Lock()
	target := s.seq
	s.mu.Unlock()
	err := s.flush(target)
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.f != nil {
		if cerr := s.f.Close(); err == nil {
			err = cerr
		}
		s.f = nil
	}
	return err
}

// ---- snapshots -------------------------------------------------------------

func (s *Storage) snapPath(id string) string {
	h := sha256.Sum256([]byte(id))
	return filepath.Join(s.dir, "snap", hex.EncodeToString(h[:12])+".snap")
}

// snapDataPath is where the image of a group's snapshot at index is kept
// when it is a file.
func (s *Storage) snapDataPath(id string, index uint64) string {
	return strings.TrimSuffix(s.snapPath(id), ".snap") + fmt.Sprintf(".%016x.data", index)
}

// WriteSnapshotFile writes the image of a group's snapshot at index with
// write and returns its path once it is durable.
func (s *Storage) WriteSnapshotFile(id string, index uint64, write func(io.Writer) error) (string, error) {
	path := s.snapDataPath(id, index)
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return "", err
	}
	bw := bufio.NewWriterSize(f, 1<<20)
	err = write(bw)
	if err == nil {
		err = bw.Flush()
	}
	if err == nil && s.sync {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	return path, nil
}

// IncomingSnapshotPath is where a snapshot image received in chunks from
// another member is written; Save adopts it.
func (s *Storage) IncomingSnapshotPath(id string, index uint64) string {
	return s.snapDataPath(id, index) + ".in"
}

// adoptSnapshotFile makes snap's image file the group's own: a file of this
// storage is renamed into place, any other (another member's, in tests)
// copied.
func (s *Storage) adoptSnapshotFile(id string, snap *Snapshot) error {
	final := s.snapDataPath(id, snap.Index)
	if snap.File == final {
		return nil
	}
	if filepath.Dir(snap.File) == filepath.Join(s.dir, "snap") {
		if s.sync {
			f, err := os.Open(snap.File)
			if err != nil {
				return err
			}
			err = f.Sync()
			f.Close()
			if err != nil {
				return err
			}
		}
		if err := os.Rename(snap.File, final); err != nil {
			return err
		}
	} else {
		src, err := os.Open(snap.File)
		if err != nil {
			return err
		}
		defer src.Close()
		if _, err := s.WriteSnapshotFile(id, snap.Index, func(w io.Writer) error {
			_, err := io.Copy(w, src)
			return err
		}); err != nil {
			return err
		}
	}
	snap.File = final
	return nil
}

// dropOldSnapshotFiles deletes a group's snapshot images other than keep
// (all of them when keep is empty).
func (s *Storage) dropOldSnapshotFiles(id, keep string) {
	files, _ := filepath.Glob(strings.TrimSuffix(s.snapPath(id), ".snap") + ".*.data")
	for _, f := range files {
		if f != keep {
			_ = os.Remove(f)
		}
	}
}

func (s *Storage) writeSnapshot(id string, snap *Snapshot) error {
	if snap.File != "" {
		if err := s.adoptSnapshotFile(id, snap); err != nil {
			return err
		}
	}
	b := []byte("BMQS")
	b = binary.AppendUvarint(b, uint64(len(id)))
	b = append(b, id...)
	b = binary.AppendUvarint(b, snap.Index)
	b = binary.AppendUvarint(b, snap.Term)
	m := snap.Membership.Encode()
	b = binary.AppendUvarint(b, uint64(len(m)))
	b = append(b, m...)
	b = binary.AppendUvarint(b, uint64(len(snap.Data)))
	b = append(b, snap.Data...)
	if snap.File != "" {
		// Older snapshots end after Data; this one names its image.
		name := filepath.Base(snap.File)
		b = binary.AppendUvarint(b, uint64(len(name)))
		b = append(b, name...)
	}
	b = binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, crcTable))
	path := s.snapPath(id)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	if s.sync {
		f, err := os.Open(tmp)
		if err != nil {
			return err
		}
		err = f.Sync()
		f.Close()
		if err != nil {
			return err
		}
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	syncDir(filepath.Join(s.dir, "snap"))
	s.dropOldSnapshotFiles(id, snap.File)
	return nil
}

func (s *Storage) loadSnapshots() error {
	dir := filepath.Join(s.dir, "snap")
	names, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	var images []string
	used := map[string]bool{}
	for _, n := range names {
		if strings.HasSuffix(n.Name(), ".data") {
			images = append(images, n.Name())
			continue
		}
		if !strings.HasSuffix(n.Name(), ".snap") {
			_ = os.Remove(filepath.Join(dir, n.Name())) // unfinished writes and transfers
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, n.Name()))
		if err != nil {
			return err
		}
		if len(b) < 8 || string(b[:4]) != "BMQS" ||
			crc32.Checksum(b[:len(b)-4], crcTable) != binary.LittleEndian.Uint32(b[len(b)-4:]) {
			return fmt.Errorf("raft: corrupt snapshot %s", n.Name())
		}
		d := decoder{b: b[4 : len(b)-4]}
		id := d.str()
		snap := &Snapshot{Index: d.uvarint(), Term: d.uvarint()}
		mb := d.bytes()
		snap.Data = d.bytes()
		if len(d.b) > 0 {
			name := d.str()
			snap.File = filepath.Join(dir, name)
			used[name] = true
		}
		if d.err != nil {
			return fmt.Errorf("raft: corrupt snapshot %s: %v", n.Name(), d.err)
		}
		if snap.Membership, err = DecodeMembership(mb); err != nil {
			return fmt.Errorf("raft: corrupt snapshot %s: %v", n.Name(), err)
		}
		g := s.group(id)
		g.snap = snap
	}
	for _, name := range images {
		if !used[name] {
			_ = os.Remove(filepath.Join(dir, name))
		}
	}
	return nil
}

func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
}

// decoder reads the WAL's varint encoding.
type decoder struct {
	b   []byte
	err error
}

func (d *decoder) uvarint() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.err = errors.New("truncated record")
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *decoder) byte() byte {
	if d.err != nil || len(d.b) == 0 {
		d.err = errors.New("truncated record")
		return 0
	}
	c := d.b[0]
	d.b = d.b[1:]
	return c
}

func (d *decoder) bytes() []byte {
	n := d.uvarint()
	if d.err != nil {
		return nil
	}
	if uint64(len(d.b)) < n {
		d.err = errors.New("truncated record")
		return nil
	}
	v := append([]byte(nil), d.b[:n]...)
	d.b = d.b[n:]
	return v
}

func (d *decoder) str() string { return string(d.bytes()) }
