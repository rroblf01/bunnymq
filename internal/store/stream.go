package store

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"hash/fnv"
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

// A stream is an append-only log, kept like RabbitMQ's osiris: a directory
// of segment files, each a sequence of chunks. A chunk is the batch of
// messages written by one commit:
//
//	magic     uint32  "BST1"
//	crc       uint32  CRC-32C of everything after this field
//	first     uint64  offset of the first message
//	count     uint32  number of messages
//	timestamp int64   commit time, Unix milliseconds
//	dataLen   uint32  bytes of message records
//	filterLen uint16  bytes of the filter (Bloom filter of filter values)
//	flags     uint16  bit 0: the chunk has messages without a filter value
//	                  bit 1: a tracking chunk (see below)
//	                  bit 2: the records are followed by a writer trailer
//	                  bit 3: an 8-byte Raft index ends the data (replicated
//	                  streams, see stream_replica.go)
//	filter    [filterLen]byte
//	records   dataLen bytes of (length uint32, message payload), then the
//	          writer trailer: count uint16, then (length uint16, reference,
//	          sequence uint64) for each publisher with messages in the chunk
//
// A tracking chunk, like osiris', holds no messages but uses up one offset:
// its data is a list of (kind byte 'O' or 'W', length uint16, reference,
// value uint64): the offsets consumers stored ('O') and the last publishing
// sequence of named publishers ('W'). Every segment after the first starts
// with one holding the whole tracking state, so recovery reads only the
// segments from the last of those on.
//
// Messages are numbered with consecutive offsets. As in RabbitMQ, starting a
// new segment uses up one offset (osiris writes a tracking chunk there), so
// offsets are not always contiguous. Retention deletes whole segments from the
// start of the stream. Only committed chunks are visible to readers.
const (
	streamMagic     = 0x42535431 // "BST1"
	chunkHeaderLen  = 36
	chunkUnfiltered = 1
	chunkTracking   = 2
	chunkWriters    = 4
	chunkRaft       = 8
	maxChunkData    = 1 << 30

	// DefaultStreamSegmentBytes is x-stream-max-segment-size-bytes's default.
	DefaultStreamSegmentBytes = 500_000_000
	// DefaultStreamFilterBytes is x-stream-filter-size-bytes's default.
	DefaultStreamFilterBytes = 16
)

// StreamRetention configures a stream: its segment size and retention.
type StreamRetention struct {
	MaxSegmentBytes int64         // 0: DefaultStreamSegmentBytes
	MaxBytes        int64         // 0: no size limit
	MaxAge          time.Duration // 0: no age limit
	FilterBytes     int           // 0: DefaultStreamFilterBytes
}

type streamChunk struct {
	first      uint64
	count      uint32
	timestamp  int64
	pos        int64 // offset of the chunk header in its segment
	size       int64 // header, filter and data
	filter     []byte
	unfiltered bool
	tracking   bool // a tracking chunk: no messages
	writers    bool // has a writer trailer
	hasRaft    bool // ends with a Raft index trailer
	more       bool // ... and more chunks of the same entry follow
	ridx       uint64
}

// messages returns the number of messages the chunk holds.
func (c *streamChunk) messages() int64 {
	if c.tracking {
		return 0
	}
	return int64(c.count)
}

type streamSegment struct {
	path     string
	first    uint64 // first offset of the segment
	size     int64
	messages int64
	chunks   []streamChunk
}

type pendingMessage struct {
	payload []byte
	filter  string
	ref     string // the publisher reference, for deduplication
	seq     uint64
	track   []trackEntry // a tracking chunk instead of a message
	done    func()
}

// trackEntry is an entry of a tracking chunk.
type trackEntry struct {
	kind  byte // 'O': a stored consumer offset, 'W': a publisher sequence
	ref   string
	value uint64
}

// StreamLog is the log of one stream queue.
type StreamLog struct {
	dir        string
	syncWrites bool

	mu        sync.Mutex
	segs      []*streamSegment
	active    *os.File
	next      uint64 // offset of the next message
	messages  int64
	bytes     int64
	retention StreamRetention
	pending   []pendingMessage
	spare     []pendingMessage  // a drained pending slice, for reuse
	committed chan struct{}     // closed and replaced on every commit
	closedCh  chan struct{}     // closed by Close
	raftIdx   uint64            // the last Raft index applied (replicated streams)
	offsets   map[string]uint64 // stored consumer offsets, by reference
	writers   map[string]uint64 // last sequence of named publishers
	wake      chan struct{}
	stop      chan struct{}
	done      chan struct{}
	err       error
	closed    bool
	// closing is set when Close starts: appends are refused from then on,
	// so the writer's final commit ends even while publishers keep sending.
	closing bool
}

func (s *Store) streamDir(vhost, queue string) string {
	return filepath.Join(s.dir, "streams", queueDirName(vhost, queue))
}

// OpenStream opens or creates the log of a stream queue.
func (s *Store) OpenStream(vhost, queue string, syncWrites bool, r StreamRetention) (*StreamLog, error) {
	dir := s.streamDir(vhost, queue)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	l := &StreamLog{
		dir: dir, syncWrites: syncWrites, retention: r,
		committed: make(chan struct{}), wake: make(chan struct{}, 1),
		stop: make(chan struct{}), done: make(chan struct{}), closedCh: make(chan struct{}),
		offsets: make(map[string]uint64), writers: make(map[string]uint64),
	}
	if err := l.recover(); err != nil {
		l.closeFile()
		return nil, err
	}
	l.mu.Lock()
	l.applyRetentionLocked(time.Now())
	l.mu.Unlock()
	go l.writer()
	return l, nil
}

// DeleteStream removes the log of a stream queue after it has been closed.
func (s *Store) DeleteStream(vhost, queue string) error {
	return os.RemoveAll(s.streamDir(vhost, queue))
}

func streamSegmentName(first uint64) string { return fmt.Sprintf("%020d.stream", first) }

// recover rebuilds the chunk index from the segment files, truncating a torn
// last chunk.
func (l *StreamLog) recover() error {
	names, err := filepath.Glob(filepath.Join(l.dir, "*.stream"))
	if err != nil {
		return err
	}
	sort.Strings(names)
	for i, name := range names {
		first, err := strconv.ParseUint(strings.TrimSuffix(filepath.Base(name), ".stream"), 10, 64)
		if err != nil {
			continue
		}
		seg := &streamSegment{path: name, first: first}
		f, err := os.OpenFile(name, os.O_RDWR, 0o644)
		if err != nil {
			return err
		}
		valid, err := scanChunks(f, seg)
		if err != nil {
			f.Close()
			return err
		}
		if fi, err := f.Stat(); err == nil && fi.Size() > valid {
			if err := f.Truncate(valid); err != nil {
				f.Close()
				return err
			}
		}
		seg.size = valid
		if i == len(names)-1 {
			if _, err := f.Seek(valid, io.SeekStart); err != nil {
				f.Close()
				return err
			}
			l.active = f
		} else {
			f.Close()
		}
		l.segs = append(l.segs, seg)
		l.bytes += seg.size
		l.messages += seg.messages
		if n := len(seg.chunks); n > 0 {
			c := seg.chunks[n-1]
			l.next = c.first + uint64(c.count)
		} else if seg.first > l.next {
			l.next = seg.first
		}
	}
	if err := l.dropIncomplete(); err != nil {
		return err
	}
	return l.recoverTracking()
}

// recoverTracking rebuilds the stored offsets and publisher sequences from
// the tracking chunks and writer trailers, starting at the last segment that
// begins with a tracking snapshot.
func (l *StreamLog) recoverTracking() error {
	start := 0
	for i := len(l.segs) - 1; i >= 0; i-- {
		if cs := l.segs[i].chunks; len(cs) > 0 && cs[0].tracking {
			start = i
			break
		}
	}
	for _, seg := range l.segs[start:] {
		var f *os.File
		for _, c := range seg.chunks {
			if !c.tracking && !c.writers {
				continue
			}
			if f == nil {
				var err error
				if f, err = os.Open(seg.path); err != nil {
					return err
				}
			}
			data, err := readChunkData(f, c, nil)
			if err != nil {
				f.Close()
				return err
			}
			if c.tracking {
				if c.hasRaft && len(data) >= 8 {
					data = data[:len(data)-8]
				}
				for _, e := range decodeTracking(data) {
					l.applyTrack(e)
				}
				continue
			}
			for _, e := range decodeWriters(data, c.count) {
				l.writers[e.ref] = e.value
			}
		}
		if f != nil {
			f.Close()
		}
	}
	return nil
}

func (l *StreamLog) applyTrack(e trackEntry) {
	switch e.kind {
	case 'O':
		l.offsets[e.ref] = e.value
	case 'W':
		l.writers[e.ref] = e.value
	}
}

// readChunkData reads the records of a chunk (after its filter) into buf,
// or a new buffer when buf is nil.
func readChunkData(f *os.File, c streamChunk, buf *[]byte) ([]byte, error) {
	var data []byte
	if buf != nil {
		data = growChunkBuf(buf, int(c.size))
	} else {
		data = make([]byte, c.size)
	}
	if _, err := f.ReadAt(data, c.pos); err != nil {
		return nil, err
	}
	_, filterLen, dataLen, ok := parseChunkHeader(data)
	if !ok || chunkHeaderLen+filterLen+dataLen != len(data) {
		return nil, fmt.Errorf("store: corrupt stream chunk at offset %d", c.first)
	}
	return data[chunkHeaderLen+filterLen:], nil
}

// Chunk buffers are pooled: the writer encodes every chunk into one and the
// readers read into one, so a busy stream does not allocate (and clear) a
// large buffer per chunk, and an idle one holds none.
var chunkBufs sync.Pool

// chunkTarget bounds the messages of a chunk (at least one message is always
// taken), and so the pooled buffers.
const chunkTarget = 1 << 20

func getChunkBuf() *[]byte {
	if p, ok := chunkBufs.Get().(*[]byte); ok {
		return p
	}
	return new([]byte)
}

func putChunkBuf(p *[]byte) {
	if p != nil && cap(*p) <= 2*chunkTarget {
		chunkBufs.Put(p)
	}
}

// growChunkBuf returns *p resized to n bytes, reallocated if it is too small.
func growChunkBuf(p *[]byte, n int) []byte {
	if cap(*p) < n {
		*p = make([]byte, n)
	}
	*p = (*p)[:n]
	return *p
}

// decodeTracking parses the data of a tracking chunk.
func decodeTracking(data []byte) []trackEntry {
	var out []trackEntry
	for len(data) >= 3 {
		n := int(binary.BigEndian.Uint16(data[1:3]))
		if len(data) < 3+n+8 {
			break
		}
		out = append(out, trackEntry{kind: data[0], ref: string(data[3 : 3+n]), value: binary.BigEndian.Uint64(data[3+n:])})
		data = data[3+n+8:]
	}
	return out
}

func encodeTracking(entries []trackEntry) []byte {
	var b []byte
	for _, e := range entries {
		b = append(b, e.kind)
		b = binary.BigEndian.AppendUint16(b, uint16(len(e.ref)))
		b = append(b, e.ref...)
		b = binary.BigEndian.AppendUint64(b, e.value)
	}
	return b
}

// decodeWriters parses the writer trailer after the count records of data.
func decodeWriters(data []byte, count uint32) []trackEntry {
	for i := uint32(0); i < count; i++ {
		if len(data) < 4 {
			return nil
		}
		n := int(binary.BigEndian.Uint32(data))
		if len(data) < 4+n {
			return nil
		}
		data = data[4+n:]
	}
	if len(data) < 2 {
		return nil
	}
	n := int(binary.BigEndian.Uint16(data))
	data = data[2:]
	out := make([]trackEntry, 0, n)
	for i := 0; i < n && len(data) >= 2; i++ {
		rl := int(binary.BigEndian.Uint16(data))
		if len(data) < 2+rl+8 {
			break
		}
		out = append(out, trackEntry{kind: 'W', ref: string(data[2 : 2+rl]), value: binary.BigEndian.Uint64(data[2+rl:])})
		data = data[2+rl+8:]
	}
	return out
}

// scanChunks indexes the valid chunks of a segment and returns the size of
// its valid prefix.
func scanChunks(f *os.File, seg *streamSegment) (int64, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return 0, err
	}
	var pos int64
	hdr := make([]byte, chunkHeaderLen)
	for {
		if _, err := io.ReadFull(f, hdr); err != nil {
			return pos, nil
		}
		c, filterLen, dataLen, ok := parseChunkHeader(hdr)
		if !ok {
			return pos, nil
		}
		rest := make([]byte, filterLen+dataLen)
		if _, err := io.ReadFull(f, rest); err != nil {
			return pos, nil
		}
		h := crc32.New(crcTable)
		h.Write(hdr[8:])
		h.Write(rest)
		if h.Sum32() != binary.BigEndian.Uint32(hdr[4:8]) {
			return pos, nil
		}
		if filterLen > 0 {
			c.filter = append([]byte(nil), rest[:filterLen]...)
		}
		if c.hasRaft {
			if len(rest) < filterLen+8 {
				return pos, nil
			}
			v := binary.BigEndian.Uint64(rest[len(rest)-8:])
			c.ridx, c.more = v&^raftMore, v&raftMore != 0
		}
		c.pos = pos
		c.size = int64(chunkHeaderLen + filterLen + dataLen)
		seg.chunks = append(seg.chunks, c)
		seg.messages += c.messages()
		pos += c.size
	}
}

func parseChunkHeader(hdr []byte) (streamChunk, int, int, bool) {
	if binary.BigEndian.Uint32(hdr[0:4]) != streamMagic {
		return streamChunk{}, 0, 0, false
	}
	c := streamChunk{
		first:     binary.BigEndian.Uint64(hdr[8:16]),
		count:     binary.BigEndian.Uint32(hdr[16:20]),
		timestamp: int64(binary.BigEndian.Uint64(hdr[20:28])),
	}
	dataLen := int(binary.BigEndian.Uint32(hdr[28:32]))
	filterLen := int(binary.BigEndian.Uint16(hdr[32:34]))
	flags := binary.BigEndian.Uint16(hdr[34:36])
	c.unfiltered = flags&chunkUnfiltered != 0
	c.tracking = flags&chunkTracking != 0
	c.writers = flags&chunkWriters != 0
	c.hasRaft = flags&chunkRaft != 0
	if dataLen > maxChunkData {
		return streamChunk{}, 0, 0, false
	}
	return c, filterLen, dataLen, true
}

// SetRetention changes the segment size and retention, applying it now.
func (l *StreamLog) SetRetention(r StreamRetention) {
	l.mu.Lock()
	l.retention = r
	l.applyRetentionLocked(time.Now())
	l.mu.Unlock()
}

// Append adds a message; done, when not nil, runs once it is committed
// (fsynced when the log syncs writes). filter is its x-stream-filter-value.
func (l *StreamLog) Append(m *model.Message, filter string, done func()) error {
	_, err := l.AppendFrom(m, filter, "", 0, done)
	return err
}

// AppendFrom adds a message from a publisher. A named publisher (ref not
// empty) is deduplicated as by RabbitMQ: a message whose sequence is not
// above the publisher's last one is dropped, and dup is true (done is then
// not called).
func (l *StreamLog) AppendFrom(m *model.Message, filter, ref string, seq uint64, done func()) (dup bool, err error) {
	payload := appendPayload(make([]byte, 0, payloadSizeHint(m)), model.Entry{Message: m})
	if len(payload) > maxRecordLen {
		return false, errors.New("store: message too large")
	}
	l.mu.Lock()
	if err := l.usableLocked(); err != nil {
		l.mu.Unlock()
		return false, err
	}
	if ref != "" {
		if last, ok := l.writers[ref]; ok && seq <= last {
			l.mu.Unlock()
			return true, nil
		}
		l.writers[ref] = seq
	}
	l.pending = append(l.pending, pendingMessage{payload: payload, filter: filter, ref: ref, seq: seq, done: done})
	l.mu.Unlock()
	l.wakeWriter()
	return false, nil
}

// StoreOffset stores a consumer's offset under a reference, in a tracking
// chunk (which uses up an offset, as in RabbitMQ).
func (l *StreamLog) StoreOffset(ref string, offset uint64) error {
	l.mu.Lock()
	if err := l.usableLocked(); err != nil {
		l.mu.Unlock()
		return err
	}
	l.offsets[ref] = offset
	l.pending = append(l.pending, pendingMessage{track: []trackEntry{{kind: 'O', ref: ref, value: offset}}})
	l.mu.Unlock()
	l.wakeWriter()
	return nil
}

// QueryOffset returns the offset stored under a reference.
func (l *StreamLog) QueryOffset(ref string) (uint64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	o, ok := l.offsets[ref]
	return o, ok
}

// WriterSequence returns the last sequence of a named publisher (0 when it
// has published nothing).
func (l *StreamLog) WriterSequence(ref string) uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.writers[ref]
}

// Closed is closed once the log is closed (the stream deleted, or the
// broker stopping).
func (l *StreamLog) Closed() <-chan struct{} { return l.closedCh }

func (l *StreamLog) usableLocked() error {
	if l.closed || l.closing {
		return ErrStreamClosed
	}
	return l.err
}

func (l *StreamLog) wakeWriter() {
	select {
	case l.wake <- struct{}{}:
	default:
	}
}

// writer commits pending messages, one chunk per batch.
func (l *StreamLog) writer() {
	defer close(l.done)
	for {
		select {
		case <-l.wake:
		case <-l.stop:
			l.commit()
			return
		}
		l.commit()
	}
}

// maxGroupChunks bounds the chunks written before one fsync, so publishers
// keep getting confirms while others keep the writer busy.
const maxGroupChunks = 64

// commit writes every pending message, as many chunks as needed. Durable
// streams group-commit: the chunks written in a round are synced once, then
// their messages are confirmed. Readers see each chunk once it is written.
func (l *StreamLog) commit() {
	var batches [][]pendingMessage
	for {
		batches = batches[:0]
		for len(batches) < maxGroupChunks {
			batch, ok := l.commitChunk()
			if !ok {
				break
			}
			if batch != nil {
				batches = append(batches, batch)
			}
		}
		if len(batches) == 0 {
			return
		}
		if l.syncWrites {
			l.mu.Lock()
			f, failed := l.active, l.err != nil
			l.mu.Unlock()
			if f != nil && !failed {
				if err := f.Sync(); err != nil {
					l.mu.Lock()
					l.err = err
					l.mu.Unlock()
				}
			}
		}
		for _, batch := range batches {
			for _, p := range batch {
				if p.done != nil {
					p.done()
				}
			}
			l.recycle(batch)
		}
	}
}

// commitChunk writes the pending messages that fit in the active segment as
// one chunk (at least one message, rolling first when the segment is full),
// like osiris, which checks the segment size before every chunk. It reports
// whether anything was taken, and returns the batch written, to be confirmed
// by the caller once synced (nil when there is nothing to confirm).
func (l *StreamLog) commitChunk() ([]pendingMessage, bool) {
	l.mu.Lock()
	if len(l.pending) == 0 {
		l.mu.Unlock()
		return nil, false
	}
	if l.err != nil {
		batch := l.pending
		l.pending = nil
		l.mu.Unlock()
		for _, p := range batch {
			if p.done != nil {
				p.done()
			}
		}
		return nil, false
	}
	now := time.Now()
	limit := l.segmentLimitLocked()
	if l.active == nil || l.segs[len(l.segs)-1].size >= limit {
		if err := l.rollLocked(now); err != nil {
			l.err = err
			l.mu.Unlock()
			return nil, true // the next round releases the pending messages
		}
	}
	seg := l.segs[len(l.segs)-1]
	var batch []pendingMessage
	var c streamChunk
	var buf []byte
	var pooled *[]byte
	if track := l.pending[0].track; track != nil {
		batch = l.pending[:1:1]
		l.pending = l.pending[1:]
		c = streamChunk{first: l.next, count: 1, timestamp: now.UnixMilli(), pos: seg.size, tracking: true}
		buf = encodeChunkData(&c, nil, encodeTracking(track))
	} else {
		room := limit - seg.size - chunkHeaderLen - int64(l.filterBytesLocked())
		n, size := 1, int64(4+len(l.pending[0].payload))
		for n < len(l.pending) && l.pending[n].track == nil {
			next := int64(4 + len(l.pending[n].payload))
			if size+next > room || size+next > chunkTarget {
				break
			}
			size += next
			n++
		}
		batch = l.takePendingLocked(n)
		c = streamChunk{first: l.next, count: uint32(len(batch)), timestamp: now.UnixMilli(), pos: seg.size}
		pooled = getChunkBuf()
		buf = l.encodeChunk(&c, batch, pooled)
	}
	f := l.active
	l.mu.Unlock()

	_, err := f.Write(buf)
	size := int64(len(buf))
	putChunkBuf(pooled)

	l.mu.Lock()
	if err != nil {
		l.err = err
	} else {
		c.size = size
		seg.chunks = append(seg.chunks, c)
		seg.size += c.size
		seg.messages += c.messages()
		l.bytes += c.size
		l.messages += c.messages()
		l.next = c.first + uint64(c.count)
		close(l.committed)
		l.committed = make(chan struct{})
	}
	l.mu.Unlock()
	return batch, true
}

// takePendingLocked removes the first n pending messages. Taking all of them
// swaps in the spare slice, so the two alternate as a busy stream commits
// chunk after chunk instead of growing a new slice each time.
func (l *StreamLog) takePendingLocked(n int) []pendingMessage {
	if n < len(l.pending) {
		batch := l.pending[:n:n]
		l.pending = l.pending[n:]
		return batch
	}
	batch := l.pending
	l.pending, l.spare = l.spare, nil
	return batch
}

// recycle keeps a committed batch's array as the spare pending slice.
func (l *StreamLog) recycle(batch []pendingMessage) {
	if cap(batch) > 1<<16 {
		return
	}
	clear(batch)
	l.mu.Lock()
	if l.spare == nil {
		l.spare = batch[:0]
	}
	l.mu.Unlock()
}

func (l *StreamLog) segmentLimitLocked() int64 {
	if l.retention.MaxSegmentBytes > 0 {
		return l.retention.MaxSegmentBytes
	}
	return DefaultStreamSegmentBytes
}

// rollLocked starts a new segment and applies retention.
func (l *StreamLog) rollLocked(now time.Time) error {
	snapshot := len(l.segs) > 0 // osiris' tracking chunk at the start of a segment
	path := filepath.Join(l.dir, streamSegmentName(l.next))
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if l.syncWrites {
		if d, err := os.Open(l.dir); err == nil {
			_ = d.Sync()
			d.Close()
		}
	}
	seg := &streamSegment{path: path, first: l.next}
	if snapshot {
		c := streamChunk{first: l.next, count: 1, timestamp: now.UnixMilli(), tracking: true}
		buf := encodeChunkData(&c, nil, encodeTracking(l.trackingSnapshotLocked()))
		if _, err := f.Write(buf); err != nil {
			f.Close()
			return err
		}
		c.size = int64(len(buf))
		seg.chunks = append(seg.chunks, c)
		seg.size = c.size
		l.bytes += c.size
		l.next++
	}
	l.closeFileLocked()
	l.active = f
	l.segs = append(l.segs, seg)
	l.applyRetentionLocked(now)
	return nil
}

// trackingSnapshotLocked returns the whole tracking state, sorted.
func (l *StreamLog) trackingSnapshotLocked() []trackEntry {
	out := make([]trackEntry, 0, len(l.offsets)+len(l.writers))
	for _, k := range sortedRefs(l.offsets) {
		out = append(out, trackEntry{kind: 'O', ref: k, value: l.offsets[k]})
	}
	for _, k := range sortedRefs(l.writers) {
		out = append(out, trackEntry{kind: 'W', ref: k, value: l.writers[k]})
	}
	return out
}

func sortedRefs(m map[string]uint64) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// applyRetentionLocked deletes the oldest segments while the stream is over
// max-length-bytes, or while their newest chunk is older than max-age. The
// active segment is kept.
func (l *StreamLog) applyRetentionLocked(now time.Time) {
	r := l.retention
	for len(l.segs) > 1 {
		old := l.segs[0]
		over := r.MaxBytes > 0 && l.bytes > r.MaxBytes
		if !over && r.MaxAge > 0 {
			newest := int64(0)
			if n := len(old.chunks); n > 0 {
				newest = old.chunks[n-1].timestamp
			}
			over = newest < now.Add(-r.MaxAge).UnixMilli()
		}
		if !over {
			return
		}
		_ = os.Remove(old.path)
		l.bytes -= old.size
		l.messages -= old.messages
		l.segs = l.segs[1:]
	}
}

func (l *StreamLog) filterBytesLocked() int {
	if l.retention.FilterBytes > 0 {
		return l.retention.FilterBytes
	}
	return DefaultStreamFilterBytes
}

// encodeChunk encodes a chunk of messages into *buf.
func (l *StreamLog) encodeChunk(c *streamChunk, batch []pendingMessage, buf *[]byte) []byte {
	var filter []byte
	for _, p := range batch {
		if p.filter == "" {
			c.unfiltered = true
			continue
		}
		if filter == nil {
			filter = make([]byte, l.filterBytesLocked())
		}
		bloomAdd(filter, p.filter)
	}
	c.filter = filter
	dataLen := 0
	var writers map[string]uint64
	for _, p := range batch {
		dataLen += 4 + len(p.payload)
		if p.ref != "" {
			if writers == nil {
				writers = map[string]uint64{}
			}
			writers[p.ref] = max(writers[p.ref], p.seq)
		}
	}
	if len(writers) > 0 {
		dataLen += 2
		for ref := range writers {
			dataLen += 2 + len(ref) + 8
		}
	}
	b := growChunkBuf(buf, chunkHeaderLen+len(filter)+dataLen+8)[:chunkHeaderLen]
	b = append(b, filter...)
	for _, p := range batch {
		b = binary.BigEndian.AppendUint32(b, uint32(len(p.payload)))
		b = append(b, p.payload...)
	}
	if len(writers) > 0 {
		c.writers = true
		b = binary.BigEndian.AppendUint16(b, uint16(len(writers)))
		for _, ref := range sortedRefs(writers) {
			b = binary.BigEndian.AppendUint16(b, uint16(len(ref)))
			b = append(b, ref...)
			b = binary.BigEndian.AppendUint64(b, writers[ref])
		}
	}
	b = appendRaftTrailer(c, b)
	return finishChunk(c, b, len(filter))
}

// encodeChunkData encodes a chunk with its filter and data.
func encodeChunkData(c *streamChunk, filter, data []byte) []byte {
	buf := make([]byte, chunkHeaderLen, chunkHeaderLen+len(filter)+len(data))
	buf = append(buf, filter...)
	buf = append(buf, data...)
	buf = appendRaftTrailer(c, buf)
	return finishChunk(c, buf, len(filter))
}

// finishChunk fills in the header of a chunk encoded after it in buf.
func finishChunk(c *streamChunk, buf []byte, filterLen int) []byte {
	clear(buf[:chunkHeaderLen])
	binary.BigEndian.PutUint32(buf[0:4], streamMagic)
	binary.BigEndian.PutUint64(buf[8:16], c.first)
	binary.BigEndian.PutUint32(buf[16:20], c.count)
	binary.BigEndian.PutUint64(buf[20:28], uint64(c.timestamp))
	binary.BigEndian.PutUint32(buf[28:32], uint32(len(buf)-chunkHeaderLen-filterLen))
	binary.BigEndian.PutUint16(buf[32:34], uint16(filterLen))
	var flags uint16
	if c.unfiltered {
		flags |= chunkUnfiltered
	}
	if c.tracking {
		flags |= chunkTracking
	}
	if c.writers {
		flags |= chunkWriters
	}
	if c.hasRaft {
		flags |= chunkRaft
	}
	binary.BigEndian.PutUint16(buf[34:36], flags)
	binary.BigEndian.PutUint32(buf[4:8], crc32.Checksum(buf[8:], crcTable))
	return buf
}

// bloomAdd and bloomHas implement the chunk filter: a Bloom filter with two
// hash functions over the filter's bits.
func bloomHashes(v string, bits int) (int, int) {
	h := fnv.New64a()
	h.Write([]byte(v))
	s := h.Sum64()
	return int(s % uint64(bits)), int((s >> 32) % uint64(bits))
}

func bloomAdd(f []byte, v string) {
	a, b := bloomHashes(v, len(f)*8)
	f[a/8] |= 1 << (a % 8)
	f[b/8] |= 1 << (b % 8)
}

func bloomHas(f []byte, v string) bool {
	if len(f) == 0 {
		return false
	}
	a, b := bloomHashes(v, len(f)*8)
	return f[a/8]&(1<<(a%8)) != 0 && f[b/8]&(1<<(b%8)) != 0
}

// StreamFilter selects the chunks a filtering consumer reads, like
// RabbitMQ's x-stream-filter: a chunk is read when it may hold one of the
// values, or holds messages without a value and MatchUnfiltered is set.
type StreamFilter struct {
	Values          []string
	MatchUnfiltered bool
}

func (sf *StreamFilter) matches(c *streamChunk) bool {
	if sf == nil || len(sf.Values) == 0 {
		return true
	}
	if sf.MatchUnfiltered && c.unfiltered {
		return true
	}
	for _, v := range sf.Values {
		if bloomHas(c.filter, v) {
			return true
		}
	}
	return false
}

// Bounds returns the offset of the first retained message, the offset of the next message
// and the number of retained messages.
func (l *StreamLog) Bounds() (first, next uint64, messages int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, s := range l.segs {
		for _, c := range s.chunks {
			if !c.tracking {
				return c.first, l.next, l.messages
			}
		}
	}
	return l.next, l.next, l.messages
}

func (l *StreamLog) firstLocked() uint64 {
	for _, s := range l.segs {
		if len(s.chunks) > 0 {
			return s.chunks[0].first
		}
	}
	return l.next
}

// LastChunk returns the first offset of the last chunk ("last"), or the next
// offset when the stream is empty.
func (l *StreamLog) LastChunk() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	for i := len(l.segs) - 1; i >= 0; i-- {
		cs := l.segs[i].chunks
		for j := len(cs) - 1; j >= 0; j-- {
			if !cs[j].tracking {
				return cs[j].first
			}
		}
	}
	return l.next
}

// ChunkStats returns the first offsets of the first and last chunks and the
// last committed offset, tracking chunks included, as RabbitMQ's stream
// statistics give them; -1 when the stream has no chunk.
func (l *StreamLog) ChunkStats() (firstChunk, lastChunk, lastOffset int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	firstChunk, lastChunk, lastOffset = -1, -1, -1
	for _, s := range l.segs {
		if len(s.chunks) > 0 {
			firstChunk = int64(s.chunks[0].first)
			break
		}
	}
	for i := len(l.segs) - 1; i >= 0; i-- {
		if n := len(l.segs[i].chunks); n > 0 {
			c := l.segs[i].chunks[n-1]
			lastChunk = int64(c.first)
			lastOffset = int64(c.first + uint64(c.count) - 1)
			break
		}
	}
	return firstChunk, lastChunk, lastOffset
}

// OffsetAt returns the first offset of the first chunk committed at or after
// the given time, or the next offset when there is none.
func (l *StreamLog) OffsetAt(t time.Time) uint64 {
	ms := t.UnixMilli()
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, s := range l.segs {
		if n := len(s.chunks); n == 0 || s.chunks[n-1].timestamp < ms {
			continue
		}
		i := sort.Search(len(s.chunks), func(i int) bool { return s.chunks[i].timestamp >= ms })
		return s.chunks[i].first
	}
	return l.next
}

// ChunkOf returns the first offset of the chunk holding offset: the first
// chunk for an offset before the stream's start, and the next offset for one
// at or beyond its end.
func (l *StreamLog) ChunkOf(offset uint64) uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	if s, ci, ok := l.locateLocked(offset); ok {
		return s.chunks[ci].first
	}
	return l.next
}

// locate returns the segment and chunk holding offset, or the first chunk
// after it. ok is false when the offset is at or beyond the end.
func (l *StreamLog) locateLocked(offset uint64) (seg *streamSegment, ci int, ok bool) {
	for _, s := range l.segs {
		n := len(s.chunks)
		if n == 0 {
			continue
		}
		last := s.chunks[n-1]
		if offset >= last.first+uint64(last.count) {
			continue
		}
		i := sort.Search(n, func(i int) bool { return s.chunks[i].first+uint64(s.chunks[i].count) > offset })
		return s, i, true
	}
	return nil, 0, false
}

// StreamMessage is a message read from a stream.
type StreamMessage struct {
	Offset  uint64
	Message *model.Message
}

// StreamReader reads a stream from an offset, waiting for new messages.
type StreamReader struct {
	l      *StreamLog
	next   uint64
	filter *StreamFilter
	buf    []StreamMessage
	file   *os.File
	path   string
	raw    bool
	held   *[]byte // the pooled buffer of the last chunk read
}

// NewReader returns a reader starting at offset; an offset before the start
// of the stream starts at the first message.
func (l *StreamLog) NewReader(offset uint64, filter *StreamFilter) *StreamReader {
	return &StreamReader{l: l, next: offset, filter: filter}
}

// RawMessages makes the reader return messages published as raw AMQP 1.0
// unparsed: only their routing and AMQP10.Raw are set, and Raw is only valid
// until the next call to NextChunk (or Close). For readers that forward the
// bytes as they are, such as stream protocol consumers.
func (r *StreamReader) RawMessages() { r.raw = true }

// ErrStreamClosed is returned by Next once the log is closed.
var ErrStreamClosed = errors.New("store: stream closed")

// Next returns the next message, waiting until one is committed or stop is
// closed (then it returns nil and no error).
func (r *StreamReader) Next(stop <-chan struct{}) (*StreamMessage, error) {
	for len(r.buf) == 0 {
		from := r.next
		c, err := r.NextChunk(stop)
		if c == nil || err != nil {
			return nil, err
		}
		for _, m := range c.Messages {
			if m.Offset >= from {
				r.buf = append(r.buf, m)
			}
		}
		select {
		case <-stop:
			return nil, nil
		default:
		}
	}
	m := r.buf[0]
	r.buf[0] = StreamMessage{}
	r.buf = r.buf[1:]
	return &m, nil
}

// StreamChunk is a chunk read from a stream: its messages, all of them,
// including those before the reader's starting offset.
type StreamChunk struct {
	First     uint64
	Timestamp int64 // Unix milliseconds
	Messages  []StreamMessage
}

// NextChunk returns the next chunk of messages that passes the reader's
// filter, waiting until one is committed or stop is closed (then it returns
// nil and no error). Tracking chunks are skipped.
func (r *StreamReader) NextChunk(stop <-chan struct{}) (*StreamChunk, error) {
	r.release()
	for {
		l := r.l
		l.mu.Lock()
		if l.closed {
			l.mu.Unlock()
			return nil, ErrStreamClosed
		}
		if first := l.firstLocked(); r.next < first {
			r.next = first // fell behind retention
		}
		seg, ci, ok := l.locateLocked(r.next)
		if !ok {
			wait := l.committed
			l.mu.Unlock()
			select {
			case <-wait:
				continue
			case <-stop:
				return nil, nil
			}
		}
		c := seg.chunks[ci]
		path := seg.path
		l.mu.Unlock()
		if c.tracking || !r.filter.matches(&c) {
			r.next = c.first + uint64(c.count)
			continue
		}
		msgs, err := r.readChunk(path, c)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue // deleted by retention meanwhile
			}
			return nil, err
		}
		r.next = c.first + uint64(c.count)
		return &StreamChunk{First: c.first, Timestamp: c.timestamp, Messages: msgs}, nil
	}
}

func (r *StreamReader) readChunk(path string, c streamChunk) ([]StreamMessage, error) {
	if r.path != path {
		r.Close()
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		r.file, r.path = f, path
	}
	r.held = getChunkBuf()
	rec, err := readChunkData(r.file, c, r.held)
	if err != nil {
		r.release()
		return nil, err
	}
	out := make([]StreamMessage, 0, c.count)
	for i := uint32(0); i < c.count; i++ {
		if len(rec) < 4 {
			return nil, fmt.Errorf("store: corrupt stream chunk at offset %d", c.first)
		}
		n := int(binary.BigEndian.Uint32(rec))
		if len(rec) < 4+n {
			return nil, fmt.Errorf("store: corrupt stream chunk at offset %d", c.first)
		}
		e, ok := decodeMessageWith(rec[4:4+n], r.raw)
		if !ok {
			return nil, fmt.Errorf("store: corrupt stream message at offset %d", c.first+uint64(i))
		}
		out = append(out, StreamMessage{Offset: c.first + uint64(i), Message: e.Message})
		rec = rec[4+n:]
	}
	if !r.raw {
		r.release() // the messages were copied out
	}
	return out, nil
}

// release returns the buffer of the last chunk read to the pool.
func (r *StreamReader) release() {
	putChunkBuf(r.held)
	r.held = nil
}

// Close releases the reader's file and buffer.
func (r *StreamReader) Close() {
	r.release()
	if r.file != nil {
		r.file.Close()
		r.file, r.path = nil, ""
	}
}

// Close commits pending messages and closes the log; readers waiting in Next
// return ErrStreamClosed.
func (l *StreamLog) Close() error {
	l.mu.Lock()
	if l.closed || l.closing {
		l.mu.Unlock()
		return nil
	}
	l.closing = true
	l.mu.Unlock()
	close(l.stop)
	<-l.done
	l.mu.Lock()
	l.closed = true
	close(l.committed)
	close(l.closedCh)
	l.closeFileLocked()
	err := l.err
	l.mu.Unlock()
	return err
}

func (l *StreamLog) closeFile() {
	l.mu.Lock()
	l.closeFileLocked()
	l.mu.Unlock()
}

func (l *StreamLog) closeFileLocked() {
	if l.active != nil {
		if l.syncWrites {
			_ = l.active.Sync()
		}
		l.active.Close()
		l.active = nil
	}
}

// FirstTimestamp returns the timestamp of the stream's first chunk, in Unix
// milliseconds, or 0 when it is empty.
func (l *StreamLog) FirstTimestamp() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, seg := range l.segs {
		for _, c := range seg.chunks {
			if !c.tracking {
				return c.timestamp
			}
		}
	}
	return 0
}

// Segments returns the number of segment files.
func (l *StreamLog) Segments() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.segs)
}
