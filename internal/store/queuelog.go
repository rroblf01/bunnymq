package store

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
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
)

// Each durable queue keeps its messages in a directory of segment files,
// like RabbitMQ's classic queue store: records are appended to the active
// segment, an acknowledgement flags its record in place, and a segment is
// deleted once every message in it has been acknowledged. Nothing is ever
// rewritten, so the cost of an acknowledgement does not depend on the queue
// length.
//
// Appends go to an in-memory buffer; the store's syncer writes and fsyncs
// the buffers of all queues in batches (group commit) and then calls the
// callbacks passed to Append, which is when publisher confirms are sent.

// segmentTarget is the size at which the active segment is rotated. A
// record larger than this gets a segment of its own.
const segmentTarget = 8 << 20

// maxBuffered bounds the unwritten bytes of one queue; beyond it Append
// writes the buffer itself instead of waiting for the syncer.
const maxBuffered = 1 << 20

// idleSyncInterval is how long data written without anyone waiting for it
// may stay unsynced: RabbitMQ also fsyncs at least this often.
const idleSyncInterval = 200 * time.Millisecond

func queueDirName(vhost, queue string) string {
	sum := sha256.Sum256([]byte(vhost + "\x00" + queue))
	return hex.EncodeToString(sum[:])
}

func (s *Store) queueDir(vhost, queue string) string {
	return filepath.Join(s.dir, "queues", queueDirName(vhost, queue))
}

// Loc packs a segment number and an offset in it.
func makeLoc(seg uint32, off int64) uint64 { return uint64(seg)<<32 | uint64(off) }

func splitLoc(loc uint64) (uint32, int64) { return uint32(loc >> 32), int64(loc & 0xffffffff) }

type segment struct {
	num  uint32
	f    *os.File
	size int64 // bytes in the file, including the unwritten buffer for the active segment
	live int   // records not yet acknowledged
	acks []int64
	sync bool // written since its last fsync
}

type waiter struct {
	pos int64
	fn  func()
}

// QueueLog is the message store of one durable queue.
type QueueLog struct {
	commitMu sync.Mutex // serialises commits and Close

	mu         sync.Mutex
	dir        string
	syncWrites bool
	syncer     *syncer
	segs       map[uint32]*segment
	active     *segment
	buf        []byte // records not yet written to the active segment
	bufStart   int64  // offset of buf[0] in the active segment
	written    int64  // total bytes appended (a position, not a size)
	durable    int64  // position up to which data is durable
	waiters    []waiter
	toSync     []*segment // rotated segments still to fsync
	dead       []*segment // fully acknowledged segments to delete
	dirSync    bool       // a segment file was created since the last fsync
	lastSync   time.Time
	lastAcks   time.Time // when acknowledgement flags were last written
	ackCount   int       // acknowledgements not yet written
	err        error     // fatal: an fsync or flag write failed
	werr       error     // the last write of buf failed (a full disk); retried
	closed     bool
}

// writeAt writes to a segment file; tests replace it to simulate a full disk.
var writeAt = func(f *os.File, b []byte, off int64) (int, error) { return f.WriteAt(b, off) }

// OpenQueue opens or creates the message store of a durable queue and
// returns its live messages in publication order. Only the first resident
// messages are loaded (all of them when resident is negative); the others are
// returned paged out, with a nil Message, to be read with Read when needed. A
// queue log written by an earlier release is migrated.
func (s *Store) OpenQueue(vhost, queue string, syncWrites bool, resident int) (*QueueLog, []model.Entry, error) {
	dir := s.queueDir(vhost, queue)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, nil, err
	}
	l := &QueueLog{
		dir: dir, syncWrites: syncWrites, syncer: s.syncer,
		segs: make(map[uint32]*segment), lastSync: time.Now(),
	}
	entries, last, err := l.recover(resident)
	if err != nil {
		l.closeFiles()
		return nil, nil, err
	}
	if err := l.rotateLocked(last + 1); err != nil {
		l.closeFiles()
		return nil, nil, err
	}
	legacy := filepath.Join(s.dir, "queues", queueDirName(vhost, queue)+".log")
	if old, err := readLegacyLog(legacy); err == nil {
		for _, e := range old {
			loc, err := l.Append(e, nil)
			if err != nil {
				l.closeFiles()
				return nil, nil, err
			}
			e.Loc = loc
			e.Size = len(e.Message.Body)
			entries = append(entries, e)
		}
		if err := l.commit(true); err != nil {
			l.closeFiles()
			return nil, nil, err
		}
		_ = os.Remove(legacy)
	}
	return l, entries, nil
}

// HasQueue reports whether a queue has a message store on disk.
func (s *Store) HasQueue(vhost, queue string) bool {
	_, err := os.Stat(s.queueDir(vhost, queue))
	return err == nil
}

// DeleteQueue removes the message store of a queue after it has been closed.
func (s *Store) DeleteQueue(vhost, queue string) error {
	legacy := filepath.Join(s.dir, "queues", queueDirName(vhost, queue)+".log")
	if err := os.Remove(legacy); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return os.RemoveAll(s.queueDir(vhost, queue))
}

func segmentName(num uint32) string { return fmt.Sprintf("%010d.seg", num) }

// recover reads every segment, flags torn tails, deletes segments without
// live messages and returns the live entries and the highest segment number.
func (l *QueueLog) recover(resident int) ([]model.Entry, uint32, error) {
	names, err := os.ReadDir(l.dir)
	if err != nil {
		return nil, 0, err
	}
	var nums []uint32
	for _, d := range names {
		name := d.Name()
		if !strings.HasSuffix(name, ".seg") {
			continue
		}
		n, err := strconv.ParseUint(strings.TrimSuffix(name, ".seg"), 10, 32)
		if err != nil || n == 0 {
			continue
		}
		nums = append(nums, uint32(n))
	}
	sort.Slice(nums, func(i, j int) bool { return nums[i] < nums[j] })
	var entries []model.Entry
	var last uint32
	for _, num := range nums {
		last = num
		path := filepath.Join(l.dir, segmentName(num))
		f, err := os.OpenFile(path, os.O_RDWR, 0o600)
		if err != nil {
			return nil, 0, err
		}
		seg := &segment{num: num, f: f}
		found, err := readSegment(seg, &resident)
		if err != nil {
			f.Close()
			return nil, 0, err
		}
		if seg.live == 0 {
			f.Close()
			_ = os.Remove(path)
			continue
		}
		l.segs[num] = seg
		entries = append(entries, found...)
	}
	return entries, last, nil
}

// readSegment scans a segment, truncating it after the last valid record.
// Once *resident messages have been loaded (it counts down; negative means no
// limit), the remaining ones are returned paged out.
func readSegment(seg *segment, resident *int) ([]model.Entry, error) {
	br := bufio.NewReaderSize(seg.f, 256<<10)
	var entries []model.Entry
	var off int64
	var hdr [headerLen]byte
	for {
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			break
		}
		if binary.BigEndian.Uint32(hdr[0:4]) != recordMagicV2 {
			break
		}
		length := binary.BigEndian.Uint32(hdr[4:8])
		if length == 0 || length > maxRecordLen {
			break
		}
		payload := make([]byte, length)
		if _, err := io.ReadFull(br, payload); err != nil {
			break
		}
		if crc32.Checksum(payload, crcTable) != binary.BigEndian.Uint32(hdr[8:12]) {
			break
		}
		if hdr[flagsOffset]&(flagAcked|flagTransient) == 0 {
			if e, ok := decodeMessage(payload); ok {
				e.Loc = makeLoc(seg.num, off)
				e.Size = len(e.Message.Body)
				e.Priority = e.Message.Properties.Priority
				if *resident == 0 {
					e.Message = nil
				} else if *resident > 0 {
					*resident--
				}
				entries = append(entries, e)
				seg.live++
			}
		}
		off += headerLen + int64(length)
	}
	if err := seg.f.Truncate(off); err != nil {
		return nil, err
	}
	seg.size = off
	return entries, nil
}

// rotateLocked writes the buffer to the active segment and starts a new one.
func (l *QueueLog) rotateLocked(num uint32) error {
	if l.active != nil {
		if err := l.writeBufferLocked(); err != nil {
			return err
		}
	}
	// Create the new segment before retiring the old one, so that a failure
	// leaves the log as it was.
	f, err := os.OpenFile(filepath.Join(l.dir, segmentName(num)), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if l.active != nil {
		old := l.active
		if old.live <= 0 {
			// Nothing in it needs to survive: no fsync, just delete it.
			l.ackCount -= len(old.acks)
			old.acks = nil
			l.dead = append(l.dead, old)
			delete(l.segs, old.num)
		} else if old.sync && l.syncWrites {
			l.toSync = append(l.toSync, old)
		}
	}
	seg := &segment{num: num, f: f}
	l.segs[num] = seg
	l.active = seg
	l.bufStart = 0
	l.dirSync = true
	return nil
}

func (l *QueueLog) writeBufferLocked() error {
	if len(l.buf) == 0 {
		return nil
	}
	if _, err := writeAt(l.active.f, l.buf, l.bufStart); err != nil {
		return err
	}
	l.bufStart += int64(len(l.buf))
	l.buf = l.buf[:0]
	return nil
}

// Append adds a message and returns its location. durable, when not nil, is
// called once the message is on disk (with sync writes) or handed to the
// operating system (without), from the syncer's goroutine; it must not
// block.
func (l *QueueLog) Append(e model.Entry, durable func()) (uint64, error) {
	return l.append(e, durable, 0)
}

// AppendPaged writes a message only to free memory: it is not fsynced for
// anyone and not recovered after a restart.
func (l *QueueLog) AppendPaged(e model.Entry) (uint64, error) {
	return l.append(e, nil, flagTransient)
}

func (l *QueueLog) append(e model.Entry, durable func(), flags byte) (uint64, error) {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return 0, errors.New("store: queue log closed")
	}
	if l.err != nil {
		err := l.err
		l.mu.Unlock()
		return 0, err
	}
	if l.werr != nil {
		// The disk was full: accept new messages only once the records
		// already accepted are written.
		if err := l.writeBufferLocked(); err != nil {
			l.werr = err
			l.mu.Unlock()
			return 0, err
		}
		l.werr = nil
	}
	start := len(l.buf)
	buf, err := appendRecordFlags(l.buf, e, flags)
	if err != nil {
		l.mu.Unlock()
		return 0, err
	}
	l.buf = buf
	n := int64(len(buf) - start)
	if l.active.size > 0 && l.active.size+n > segmentTarget {
		// Move the record to a fresh segment.
		rec := append([]byte(nil), buf[start:]...)
		l.buf = buf[:start]
		if err := l.rotateLocked(l.active.num + 1); err != nil {
			if len(l.buf) > 0 {
				l.werr = err
			}
			l.mu.Unlock()
			return 0, err
		}
		l.buf = append(l.buf, rec...)
	}
	seg := l.active
	loc := makeLoc(seg.num, seg.size)
	seg.size += n
	seg.live++
	seg.sync = true
	l.written += n
	if durable != nil {
		l.waiters = append(l.waiters, waiter{pos: l.written, fn: durable})
	}
	if len(l.buf) >= maxBuffered {
		if err := l.writeBufferLocked(); err != nil {
			l.werr = err
		}
	}
	l.mu.Unlock()
	l.syncer.mark(l, durable != nil)
	return loc, nil
}

// Ack records that the message at loc was acknowledged or removed. The flag
// is written by the next commit; a crash before that can only redeliver the
// message, which AMQP's at-least-once delivery allows.
func (l *QueueLog) Ack(loc uint64) {
	if loc == 0 {
		return
	}
	num, off := splitLoc(loc)
	l.mu.Lock()
	seg, ok := l.segs[num]
	if !ok || l.closed {
		l.mu.Unlock()
		return
	}
	seg.live--
	if seg.live <= 0 && seg != l.active {
		l.ackCount -= len(seg.acks)
		seg.acks = nil
		l.dead = append(l.dead, seg)
		delete(l.segs, num)
	} else {
		seg.acks = append(seg.acks, off)
		l.ackCount++
	}
	l.mu.Unlock()
	l.syncer.mark(l, false)
}

func (l *QueueLog) commit(force bool) error {
	_, err := l.commitPending(force)
	return err
}

// commitPending writes buffered records and acknowledgement flags, fsyncs
// when sync writes are on and someone is waiting (or force is set, or the
// data has been unsynced for idleSyncInterval), deletes dead segments and
// runs the callbacks of durable messages. It reports whether work is left
// for a later commit.
func (l *QueueLog) commitPending(force bool) (bool, error) {
	l.commitMu.Lock()
	defer l.commitMu.Unlock()

	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return false, nil
	}
	// A failed write (a full disk) keeps its records buffered and is
	// retried by the next commit; their publishers are not confirmed
	// before then.
	if err := l.writeBufferLocked(); err != nil {
		l.werr = err
	} else {
		l.werr = nil
	}
	// Acknowledgement flags are written in batches: most segments die
	// (every message acknowledged) before the next batch and are deleted
	// without writing them at all.
	if l.ackCount > 0 && (force || time.Since(l.lastAcks) >= idleSyncInterval) {
		for _, seg := range l.segs {
			for _, off := range seg.acks {
				if _, err := seg.f.WriteAt([]byte{flagAcked}, off+flagsOffset); err != nil && l.err == nil {
					l.err = err
				}
			}
			seg.acks = seg.acks[:0]
		}
		l.ackCount = 0
		l.lastAcks = time.Now()
	}
	target := l.written - int64(len(l.buf)) // only what reached the file
	unsynced := target > l.durable || len(l.toSync) > 0
	needSync := l.syncWrites && unsynced &&
		(force || len(l.waiters) > 0 || time.Since(l.lastSync) >= idleSyncInterval)
	var files []*os.File
	if needSync {
		for _, seg := range l.toSync {
			if _, live := l.segs[seg.num]; live {
				files = append(files, seg.f)
			}
		}
		if l.active.sync {
			files = append(files, l.active.f)
		}
		for _, seg := range l.toSync {
			seg.sync = false
		}
		l.active.sync = false
		l.toSync = l.toSync[:0]
	}
	dirSync := needSync && l.dirSync
	l.dirSync = l.dirSync && !needSync
	dead := l.dead
	l.dead = nil
	l.mu.Unlock()

	// fsync outside the lock: publishers keep appending meanwhile, and their
	// records are part of the next batch.
	for _, f := range files {
		if err := f.Sync(); err != nil {
			l.mu.Lock()
			if l.err == nil {
				l.err = err
			}
			l.mu.Unlock()
		}
	}
	if dirSync {
		if d, err := os.Open(l.dir); err == nil {
			_ = d.Sync()
			_ = d.Close()
		}
	}
	// Dead segments are closed only here, after the fsync that may have
	// included them, since commits never run concurrently.
	for _, seg := range dead {
		_ = seg.f.Close()
		_ = os.Remove(filepath.Join(l.dir, segmentName(seg.num)))
	}
	l.mu.Lock()
	if len(dead) > 0 {
		kept := l.toSync[:0]
		for _, seg := range l.toSync {
			if _, live := l.segs[seg.num]; live {
				kept = append(kept, seg)
			}
		}
		l.toSync = kept
	}

	var ready []func()
	if needSync || !l.syncWrites {
		l.durable = target
		if needSync {
			l.lastSync = time.Now()
		}
		i := 0
		for ; i < len(l.waiters) && l.waiters[i].pos <= target; i++ {
			ready = append(ready, l.waiters[i].fn)
		}
		l.waiters = append(l.waiters[:0], l.waiters[i:]...)
	}
	pending := len(l.dead) > 0 || l.ackCount > 0 || l.werr != nil ||
		l.syncWrites && (l.written > l.durable || len(l.toSync) > 0)
	err := l.err
	if err == nil {
		err = l.werr
	}
	l.mu.Unlock()
	for _, fn := range ready {
		fn()
	}
	return pending, err
}

// Purge removes the messages at the given locations (a queue's ready
// messages); delivered, unacknowledged ones stay. Segments left without live
// messages are deleted by the next commit.
func (l *QueueLog) Purge(ready []uint64) {
	for _, loc := range ready {
		l.Ack(loc)
	}
}

// Sync writes and fsyncs everything appended so far.
func (l *QueueLog) Sync() error { return l.commit(true) }

// Close commits pending data and closes the segment files. Callbacks still
// waiting run once their data is durable.
func (l *QueueLog) Close() error {
	err := l.commit(true)
	l.commitMu.Lock()
	defer l.commitMu.Unlock()
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return err
	}
	l.closed = true
	waiters := l.waiters
	l.waiters = nil
	l.mu.Unlock()
	for _, w := range waiters {
		w.fn()
	}
	l.closeFiles()
	l.syncer.forget(l)
	return err
}

func (l *QueueLog) closeFiles() {
	for _, seg := range l.segs {
		_ = seg.f.Close()
	}
	for _, seg := range l.dead {
		_ = seg.f.Close()
		_ = os.Remove(filepath.Join(l.dir, segmentName(seg.num)))
	}
	l.dead = nil
}

// Segments returns the number of segment files, for tests and diagnostics.
func (l *QueueLog) Segments() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.segs) + len(l.dead)
}

// Dir is exposed for diagnostics.
func (l *QueueLog) Dir() string { return l.dir }

// readChunk is how much is read at once when paging messages back in:
// consecutive messages usually sit next to each other in a segment, so one
// read brings back many of them.
const readChunk = 1 << 20

// Read returns the messages stored at locs, in the same order. Messages that
// are next to each other on disk are read together.
func (l *QueueLog) Read(locs []uint64) ([]*model.Message, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil, errors.New("store: queue log closed")
	}
	out := make([]*model.Message, len(locs))
	var (
		chunk      []byte
		chunkSeg   uint32
		chunkStart int64
		scratch    []byte
	)
	for i, loc := range locs {
		num, off := splitLoc(loc)
		rec, ok := sliceRecord(chunk, off-chunkStart)
		if !ok || num != chunkSeg || off < chunkStart {
			seg, found := l.segs[num]
			if !found {
				return nil, fmt.Errorf("store: segment %d of message missing", num)
			}
			if seg == l.active && off >= l.bufStart {
				chunk = l.buf[off-l.bufStart:]
			} else {
				n := int64(readChunk)
				if seg.size-off < n {
					n = seg.size - off
				}
				if n < headerLen {
					return nil, errCorrupt
				}
				if seg == l.active && off+n > l.bufStart {
					// The rest of the active segment is still in buf.
					n = l.bufStart - off
				}
				if int64(cap(scratch)) < n {
					scratch = make([]byte, n)
				}
				// Only the bytes read count: the rest of scratch holds an
				// earlier chunk, whose records would pass for these.
				m, err := seg.f.ReadAt(scratch[:n], off)
				if err != nil && !errors.Is(err, io.EOF) {
					return nil, err
				}
				chunk = scratch[:m]
				if need := recordLen(chunk); need > len(chunk) && int64(need) <= seg.size-off {
					// A message larger than the chunk.
					chunk = make([]byte, need)
					m, err := seg.f.ReadAt(chunk, off)
					if err != nil && !errors.Is(err, io.EOF) {
						return nil, err
					}
					chunk = chunk[:m]
				}
			}
			chunkSeg, chunkStart = num, off
			if rec, ok = sliceRecord(chunk, 0); !ok {
				return nil, errCorrupt
			}
		}
		if crc32.Checksum(rec[headerLen:], crcTable) != binary.BigEndian.Uint32(rec[8:12]) {
			return nil, errCorrupt
		}
		e, ok := decodeMessage(rec[headerLen:])
		if !ok {
			return nil, errCorrupt
		}
		out[i] = e.Message
	}
	return out, nil
}

// recordLen returns the full length of the record starting at b[0], or 0.
func recordLen(b []byte) int {
	if len(b) < headerLen || binary.BigEndian.Uint32(b[0:4]) != recordMagicV2 {
		return 0
	}
	return headerLen + int(binary.BigEndian.Uint32(b[4:8]))
}

// sliceRecord returns the record at offset off of chunk if it is complete.
func sliceRecord(chunk []byte, off int64) ([]byte, bool) {
	if off < 0 || off >= int64(len(chunk)) {
		return nil, false
	}
	n := recordLen(chunk[off:])
	if n == 0 || int64(n) > int64(len(chunk))-off {
		return nil, false
	}
	return chunk[off : off+int64(n)], true
}

// pagingDir holds the message stores of non-durable queues, used only to page
// messages out of memory; it is emptied on start.
const pagingDir = "paging"

// OpenPaging creates a message store for a queue whose messages must not
// survive a restart. Close it with Destroy.
func (s *Store) OpenPaging() (*QueueLog, error) {
	s.mu.Lock()
	s.pagingSeq++
	n := s.pagingSeq
	s.mu.Unlock()
	dir := filepath.Join(s.dir, pagingDir, strconv.FormatUint(n, 10))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	l := &QueueLog{dir: dir, syncer: s.syncer, segs: make(map[uint32]*segment), lastSync: time.Now()}
	l.mu.Lock()
	err := l.rotateLocked(1)
	l.mu.Unlock()
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, err
	}
	return l, nil
}

// Destroy closes the store and deletes its files.
func (l *QueueLog) Destroy() error {
	err := l.Close()
	if rerr := os.RemoveAll(l.dir); err == nil {
		err = rerr
	}
	return err
}
