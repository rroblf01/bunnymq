// Package store provides dependency-free persistent storage for queue messages
// and broker metadata.
package store

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
)

// Store owns the data directory: metadata snapshots and one message store per
// durable queue, all committed to disk by a shared syncer.
type Store struct {
	dir       string
	mu        sync.Mutex
	syncer    *syncer
	pagingSeq uint64
}

// New creates the data directory if needed and starts the syncer.
func New(dir string) (*Store, error) {
	if err := os.MkdirAll(filepath.Join(dir, "queues"), 0o755); err != nil {
		return nil, err
	}
	// Paged-out messages of non-durable queues do not outlive the process.
	if err := os.RemoveAll(filepath.Join(dir, pagingDir)); err != nil {
		return nil, err
	}
	return &Store{dir: dir, syncer: newSyncer()}, nil
}

// Close stops the syncer. Queue logs must be closed first.
func (s *Store) Close() { s.syncer.close() }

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
// Numbers in untyped values are kept as json.Number, so the caller can
// restore integers exactly (see model.FromJSON).
func (s *Store) LoadJSON(name string, v any) error {
	b, err := os.ReadFile(filepath.Join(s.dir, name))
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	return dec.Decode(v)
}
