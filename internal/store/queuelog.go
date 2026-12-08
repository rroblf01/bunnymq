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
	err        error
	closed     bool
}

// OpenQueue opens or creates the message store of a durable queue and
// returns its live messages in publication order. A queue log written by an
// earlier release is migrated.
func (s *Store) OpenQueue(vhost, queue string, syncWrites bool) (*QueueLog, []model.Entry, error) {
	dir := s.queueDir(vhost, queue)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, nil, err
	}
	l := &QueueLog{
		dir: dir, syncWrites: syncWrites, syncer: s.syncer,
		segs: make(map[uint32]*segment), lastSync: time.Now(),
	}
	entries, last, err := l.recover()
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
func (l *QueueLog) recover() ([]model.Entry, uint32, error) {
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
		found, err := readSegment(seg)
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
func readSegment(seg *segment) ([]model.Entry, error) {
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
		if hdr[flagsOffset]&flagAcked == 0 {
			if e, ok := decodeMessage(payload); ok {
				e.Loc = makeLoc(seg.num, off)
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
	f, err := os.OpenFile(filepath.Join(l.dir, segmentName(num)), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return err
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
	if _, err := l.active.f.WriteAt(l.buf, l.bufStart); err != nil {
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
	start := len(l.buf)
	buf, err := appendRecord(l.buf, e)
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
			l.err = err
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
			l.err = err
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
	if err := l.writeBufferLocked(); err != nil && l.err == nil {
		l.err = err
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
	target := l.written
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
	pending := len(l.dead) > 0 || l.ackCount > 0 || l.syncWrites && (l.written > l.durable || len(l.toSync) > 0)
	err := l.err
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
