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
//	filter    [filterLen]byte
//	records   dataLen bytes of (length uint32, message payload)
//
// Messages are numbered with consecutive offsets. As in RabbitMQ, starting a
// new segment uses up one offset (osiris writes a tracking chunk there), so
// offsets are not always contiguous. Retention deletes whole segments from the
// start of the stream. Only committed chunks are visible to readers.
const (
	streamMagic     = 0x42535431 // "BST1"
	chunkHeaderLen  = 36
	chunkUnfiltered = 1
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
	done    func()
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
	committed chan struct{} // closed and replaced on every commit
	wake      chan struct{}
	stop      chan struct{}
	done      chan struct{}
	err       error
	closed    bool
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
		stop: make(chan struct{}), done: make(chan struct{}),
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
	return nil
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
		c.pos = pos
		c.size = int64(chunkHeaderLen + filterLen + dataLen)
		seg.chunks = append(seg.chunks, c)
		seg.messages += int64(c.count)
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
	c.unfiltered = binary.BigEndian.Uint16(hdr[34:36])&chunkUnfiltered != 0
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
	payload := appendPayload(nil, model.Entry{Message: m})
	if len(payload) > maxRecordLen {
		return errors.New("store: message too large")
	}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return errors.New("store: stream closed")
	}
	if l.err != nil {
		err := l.err
		l.mu.Unlock()
		return err
	}
	l.pending = append(l.pending, pendingMessage{payload: payload, filter: filter, done: done})
	l.mu.Unlock()
	select {
	case l.wake <- struct{}{}:
	default:
	}
	return nil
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

// commit writes every pending message, as many chunks as needed.
func (l *StreamLog) commit() {
	for l.commitChunk() {
	}
}

// commitChunk writes the pending messages that fit in the active segment as
// one chunk (at least one message, rolling first when the segment is full),
// like osiris, which checks the segment size before every chunk. It reports
// whether anything was taken.
func (l *StreamLog) commitChunk() bool {
	l.mu.Lock()
	if len(l.pending) == 0 {
		l.mu.Unlock()
		return false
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
		return false
	}
	now := time.Now()
	limit := l.segmentLimitLocked()
	if l.active == nil || l.segs[len(l.segs)-1].size >= limit {
		if err := l.rollLocked(now); err != nil {
			l.err = err
			l.mu.Unlock()
			return true // the next round releases the pending messages
		}
	}
	seg := l.segs[len(l.segs)-1]
	room := limit - seg.size - chunkHeaderLen - int64(l.filterBytesLocked())
	n, size := 1, int64(4+len(l.pending[0].payload))
	for n < len(l.pending) {
		next := int64(4 + len(l.pending[n].payload))
		if size+next > room {
			break
		}
		size += next
		n++
	}
	batch := l.pending[:n:n]
	l.pending = l.pending[n:]
	c := streamChunk{first: l.next, count: uint32(len(batch)), timestamp: now.UnixMilli(), pos: seg.size}
	buf := l.encodeChunk(&c, batch)
	f := l.active
	l.mu.Unlock()

	_, err := f.Write(buf)
	if err == nil && l.syncWrites {
		err = f.Sync()
	}

	l.mu.Lock()
	if err != nil {
		l.err = err
	} else {
		c.size = int64(len(buf))
		seg.chunks = append(seg.chunks, c)
		seg.size += c.size
		seg.messages += int64(c.count)
		l.bytes += c.size
		l.messages += int64(c.count)
		l.next = c.first + uint64(c.count)
		close(l.committed)
		l.committed = make(chan struct{})
	}
	l.mu.Unlock()
	for _, p := range batch {
		if p.done != nil {
			p.done()
		}
	}
	return true
}

func (l *StreamLog) segmentLimitLocked() int64 {
	if l.retention.MaxSegmentBytes > 0 {
		return l.retention.MaxSegmentBytes
	}
	return DefaultStreamSegmentBytes
}

// rollLocked starts a new segment and applies retention.
func (l *StreamLog) rollLocked(now time.Time) error {
	if len(l.segs) > 0 {
		l.next++ // osiris' tracking chunk at the start of a segment
	}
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
	l.closeFileLocked()
	l.active = f
	l.segs = append(l.segs, &streamSegment{path: path, first: l.next})
	l.applyRetentionLocked(now)
	return nil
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

func (l *StreamLog) encodeChunk(c *streamChunk, batch []pendingMessage) []byte {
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
	for _, p := range batch {
		dataLen += 4 + len(p.payload)
	}
	buf := make([]byte, chunkHeaderLen, chunkHeaderLen+len(filter)+dataLen)
	binary.BigEndian.PutUint32(buf[0:4], streamMagic)
	binary.BigEndian.PutUint64(buf[8:16], c.first)
	binary.BigEndian.PutUint32(buf[16:20], c.count)
	binary.BigEndian.PutUint64(buf[20:28], uint64(c.timestamp))
	binary.BigEndian.PutUint32(buf[28:32], uint32(dataLen))
	binary.BigEndian.PutUint16(buf[32:34], uint16(len(filter)))
	if c.unfiltered {
		binary.BigEndian.PutUint16(buf[34:36], chunkUnfiltered)
	}
	buf = append(buf, filter...)
	for _, p := range batch {
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(p.payload)))
		buf = append(buf, p.payload...)
	}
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

// Bounds returns the first retained offset, the offset of the next message
// and the number of retained messages.
func (l *StreamLog) Bounds() (first, next uint64, messages int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.firstLocked(), l.next, l.messages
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
		if n := len(l.segs[i].chunks); n > 0 {
			return l.segs[i].chunks[n-1].first
		}
	}
	return l.next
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
}

// NewReader returns a reader starting at offset; an offset before the start
// of the stream starts at the first message.
func (l *StreamLog) NewReader(offset uint64, filter *StreamFilter) *StreamReader {
	return &StreamReader{l: l, next: offset, filter: filter}
}

// ErrStreamClosed is returned by Next once the log is closed.
var ErrStreamClosed = errors.New("store: stream closed")

// Next returns the next message, waiting until one is committed or stop is
// closed (then it returns nil and no error).
func (r *StreamReader) Next(stop <-chan struct{}) (*StreamMessage, error) {
	for len(r.buf) == 0 {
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
		if !r.filter.matches(&c) {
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
		for _, m := range msgs {
			if m.Offset >= r.next {
				r.buf = append(r.buf, m)
			}
		}
		r.next = c.first + uint64(c.count)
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

func (r *StreamReader) readChunk(path string, c streamChunk) ([]StreamMessage, error) {
	if r.path != path {
		r.Close()
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		r.file, r.path = f, path
	}
	data := make([]byte, c.size)
	if _, err := r.file.ReadAt(data, c.pos); err != nil {
		return nil, err
	}
	_, filterLen, dataLen, ok := parseChunkHeader(data)
	if !ok || chunkHeaderLen+filterLen+dataLen != len(data) {
		return nil, fmt.Errorf("store: corrupt stream chunk at offset %d", c.first)
	}
	rec := data[chunkHeaderLen+filterLen:]
	out := make([]StreamMessage, 0, c.count)
	for i := uint32(0); i < c.count; i++ {
		if len(rec) < 4 {
			return nil, fmt.Errorf("store: corrupt stream chunk at offset %d", c.first)
		}
		n := int(binary.BigEndian.Uint32(rec))
		if len(rec) < 4+n {
			return nil, fmt.Errorf("store: corrupt stream chunk at offset %d", c.first)
		}
		e, ok := decodeMessage(rec[4 : 4+n])
		if !ok {
			return nil, fmt.Errorf("store: corrupt stream message at offset %d", c.first+uint64(i))
		}
		out = append(out, StreamMessage{Offset: c.first + uint64(i), Message: e.Message})
		rec = rec[4+n:]
	}
	return out, nil
}

// Close releases the reader's file.
func (r *StreamReader) Close() {
	if r.file != nil {
		r.file.Close()
		r.file, r.path = nil, ""
	}
}

// Close commits pending messages and closes the log; readers waiting in Next
// return ErrStreamClosed.
func (l *StreamLog) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.mu.Unlock()
	close(l.stop)
	<-l.done
	l.mu.Lock()
	l.closed = true
	close(l.committed)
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

// Segments returns the number of segment files.
func (l *StreamLog) Segments() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.segs)
}
