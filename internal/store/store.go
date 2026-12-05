// Package store provides dependency-free persistent storage for queue messages
// and broker metadata.
package store

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
)

const (
	recordMagic  = 0x424D5131 // "BMQ1"
	maxRecordLen = 256 << 20
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Store owns the data directory.
type Store struct {
	dir string
	mu  sync.Mutex
}

// New creates the data directory if needed.
func New(dir string) (*Store, error) {
	if err := os.MkdirAll(filepath.Join(dir, "queues"), 0o755); err != nil {
		return nil, err
	}
	return &Store{dir: dir}, nil
}

// Dir returns the data directory.
func (s *Store) Dir() string { return s.dir }

// SaveJSON writes a JSON snapshot atomically.
func (s *Store) SaveJSON(name string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	path := filepath.Join(s.dir, name)
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	if d, err := os.Open(s.dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

// LoadJSON loads a JSON snapshot. It returns os.ErrNotExist when absent.
func (s *Store) LoadJSON(name string, v any) error {
	b, err := os.ReadFile(filepath.Join(s.dir, name))
	if err != nil {
		return err
	}
	return json.Unmarshal(b, v)
}

func queueFileName(vhost, queue string) string {
	sum := sha256.Sum256([]byte(vhost + "\x00" + queue))
	return hex.EncodeToString(sum[:]) + ".log"
}

func (s *Store) queuePath(vhost, queue string) string {
	return filepath.Join(s.dir, "queues", queueFileName(vhost, queue))
}

// OpenQueue opens or creates the log for a durable queue and recovers its
// entries.
func (s *Store) OpenQueue(vhost, queue string, syncWrites bool) (*QueueLog, []model.Entry, error) {
	path := s.queuePath(vhost, queue)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return nil, nil, err
	}
	l := &QueueLog{f: f, path: path, syncWrites: syncWrites}
	entries, acked, err := l.recover()
	if err != nil {
		f.Close()
		return nil, nil, err
	}
	l.acked = acked
	if acked > 0 && acked >= len(entries) {
		if err := l.compactLocked(entries); err != nil {
			f.Close()
			return nil, nil, err
		}
	}
	return l, entries, nil
}

// DeleteQueue removes a queue log after it has been closed.
func (s *Store) DeleteQueue(vhost, queue string) error {
	err := os.Remove(s.queuePath(vhost, queue))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// QueueLog is an append-only, CRC-protected message log for one durable queue.
type QueueLog struct {
	mu         sync.Mutex
	f          *os.File
	path       string
	syncWrites bool
	acked      int
}

type recordMeta struct {
	Exchange   string           `json:"exchange"`
	RoutingKey string           `json:"routing_key"`
	Properties model.Properties `json:"properties"`
}

// Append persists a message and returns after the write is durable when sync
// writes are enabled.
func (l *QueueLog) Append(e model.Entry) error {
	meta, err := json.Marshal(recordMeta{
		Exchange:   e.Message.Exchange,
		RoutingKey: e.Message.RoutingKey,
		Properties: e.Message.Properties,
	})
	if err != nil {
		return err
	}
	payload := make([]byte, 0, 1+8+8+8+1+4+len(meta)+4+len(e.Message.Body))
	payload = append(payload, 'M')
	payload = binary.BigEndian.AppendUint64(payload, e.ID)
	payload = binary.BigEndian.AppendUint64(payload, uint64(unixNano(e.Enqueued)))
	payload = binary.BigEndian.AppendUint64(payload, uint64(unixNano(e.Expires)))
	if e.Redelivered {
		payload = append(payload, 1)
	} else {
		payload = append(payload, 0)
	}
	payload = binary.BigEndian.AppendUint32(payload, uint32(len(meta)))
	payload = append(payload, meta...)
	payload = binary.BigEndian.AppendUint32(payload, uint32(len(e.Message.Body)))
	payload = append(payload, e.Message.Body...)

	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.writeRecordLocked(payload); err != nil {
		return err
	}
	if l.syncWrites {
		return l.f.Sync()
	}
	return nil
}

// Ack records that a message was acknowledged. Ack records need not be fsynced:
// after a crash the message may be delivered again, which is allowed by AMQP's
// at-least-once semantics.
func (l *QueueLog) Ack(id uint64) error {
	payload := make([]byte, 9)
	payload[0] = 'A'
	binary.BigEndian.PutUint64(payload[1:], id)
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.writeRecordLocked(payload); err != nil {
		return err
	}
	l.acked++
	return nil
}

func (l *QueueLog) writeRecordLocked(payload []byte) error {
	var hdr [12]byte
	binary.BigEndian.PutUint32(hdr[0:4], recordMagic)
	binary.BigEndian.PutUint32(hdr[4:8], uint32(len(payload)))
	binary.BigEndian.PutUint32(hdr[8:12], crc32.Checksum(payload, crcTable))
	if _, err := l.f.Write(hdr[:]); err != nil {
		return err
	}
	_, err := l.f.Write(payload)
	return err
}

// Compact rewrites the log with only the supplied live entries.
func (l *QueueLog) Compact(entries []model.Entry) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.compactLocked(entries)
}

func (l *QueueLog) compactLocked(entries []model.Entry) error {
	dir := filepath.Dir(l.path)
	tmp, err := os.CreateTemp(dir, "compact-*.log")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	ok := false
	defer func() {
		tmp.Close()
		if !ok {
			_ = os.Remove(tmpPath)
		}
	}()
	for _, e := range entries {
		meta, err := json.Marshal(recordMeta{
			Exchange:   e.Message.Exchange,
			RoutingKey: e.Message.RoutingKey,
			Properties: e.Message.Properties,
		})
		if err != nil {
			return err
		}
		payload := make([]byte, 0, 1+8+8+8+1+4+len(meta)+4+len(e.Message.Body))
		payload = append(payload, 'M')
		payload = binary.BigEndian.AppendUint64(payload, e.ID)
		payload = binary.BigEndian.AppendUint64(payload, uint64(unixNano(e.Enqueued)))
		payload = binary.BigEndian.AppendUint64(payload, uint64(unixNano(e.Expires)))
		if e.Redelivered {
			payload = append(payload, 1)
		} else {
			payload = append(payload, 0)
		}
		payload = binary.BigEndian.AppendUint32(payload, uint32(len(meta)))
		payload = append(payload, meta...)
		payload = binary.BigEndian.AppendUint32(payload, uint32(len(e.Message.Body)))
		payload = append(payload, e.Message.Body...)

		var hdr [12]byte
		binary.BigEndian.PutUint32(hdr[0:4], recordMagic)
		binary.BigEndian.PutUint32(hdr[4:8], uint32(len(payload)))
		binary.BigEndian.PutUint32(hdr[8:12], crc32.Checksum(payload, crcTable))
		if _, err := tmp.Write(hdr[:]); err != nil {
			return err
		}
		if _, err := tmp.Write(payload); err != nil {
			return err
		}
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, l.path); err != nil {
		return err
	}
	ok = true
	f, err := os.OpenFile(l.path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	if err := l.f.Close(); err != nil {
		return err
	}
	l.f = f
	l.acked = 0
	return nil
}

func (l *QueueLog) recover() ([]model.Entry, int, error) {
	if _, err := l.f.Seek(0, io.SeekStart); err != nil {
		return nil, 0, err
	}
	br := bufio.NewReaderSize(l.f, 64<<10)
	var ordered []model.Entry
	byID := make(map[uint64]int)
	acked := make(map[uint64]bool)
	var ackCount int
	var goodOffset int64

	for {
		var hdr [12]byte
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				break
			}
			return nil, 0, err
		}
		if binary.BigEndian.Uint32(hdr[0:4]) != recordMagic {
			break
		}
		length := binary.BigEndian.Uint32(hdr[4:8])
		if length > maxRecordLen {
			break
		}
		payload := make([]byte, length)
		if _, err := io.ReadFull(br, payload); err != nil {
			break
		}
		if crc32.Checksum(payload, crcTable) != binary.BigEndian.Uint32(hdr[8:12]) {
			break
		}
		switch payload[0] {
		case 'M':
			if len(payload) < 34 {
				break
			}
			id := binary.BigEndian.Uint64(payload[1:9])
			enq := unixTime(int64(binary.BigEndian.Uint64(payload[9:17])))
			expires := unixTime(int64(binary.BigEndian.Uint64(payload[17:25])))
			redelivered := payload[25] != 0
			metaLen := int(binary.BigEndian.Uint32(payload[26:30]))
			if metaLen < 0 || 30+metaLen+4 > len(payload) {
				break
			}
			var meta recordMeta
			if err := json.Unmarshal(payload[30:30+metaLen], &meta); err != nil {
				break
			}
			bodyLen := int(binary.BigEndian.Uint32(payload[30+metaLen : 34+metaLen]))
			bodyStart := 34 + metaLen
			if bodyLen < 0 || bodyStart+bodyLen > len(payload) {
				break
			}
			body := append([]byte(nil), payload[bodyStart:bodyStart+bodyLen]...)
			msg := &model.Message{
				Exchange:   meta.Exchange,
				RoutingKey: meta.RoutingKey,
				Properties: meta.Properties,
				Body:       body,
			}
			e := model.Entry{ID: id, Message: msg, Enqueued: enq, Expires: expires, Redelivered: redelivered}
			ordered = append(ordered, e)
			byID[id] = len(ordered) - 1
		case 'A':
			if len(payload) < 9 {
				break
			}
			id := binary.BigEndian.Uint64(payload[1:9])
			acked[id] = true
			ackCount++
		}
		goodOffset += 12 + int64(length)
	}

	live := ordered[:0]
	for _, e := range ordered {
		if !acked[e.ID] {
			live = append(live, e)
		}
	}
	if _, err := l.f.Seek(goodOffset, io.SeekStart); err != nil {
		return nil, 0, err
	}
	if err := l.f.Truncate(goodOffset); err != nil {
		return nil, 0, err
	}
	return live, ackCount, nil
}

// Sync flushes pending data to stable storage.
func (l *QueueLog) Sync() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.f.Sync()
}

// Close closes the log.
func (l *QueueLog) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.f == nil {
		return nil
	}
	err := l.f.Sync()
	if cerr := l.f.Close(); err == nil {
		err = cerr
	}
	l.f = nil
	return err
}

// Purge truncates the log to zero.
func (l *QueueLog) Purge() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.f.Truncate(0); err != nil {
		return err
	}
	if _, err := l.f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	l.acked = 0
	return l.f.Sync()
}

// Acknowledged returns the number of ack records currently in the log.
func (l *QueueLog) Acknowledged() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.acked
}

// Path is exposed for diagnostics.
func (l *QueueLog) Path() string { return l.path }

func unixNano(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixNano()
}

func unixTime(n int64) time.Time {
	if n == 0 {
		return time.Time{}
	}
	return time.Unix(0, n)
}
