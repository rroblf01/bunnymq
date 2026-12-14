package raft

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
)

func ents(term uint64, from, to uint64) []Entry {
	var out []Entry
	for i := from; i <= to; i++ {
		out = append(out, Entry{Index: i, Term: term, Data: []byte(fmt.Sprintf("e%d-%d", term, i))})
	}
	return out
}

func indexes(es []Entry) []uint64 {
	var out []uint64
	for _, e := range es {
		out = append(out, e.Index)
	}
	return out
}

func mustOpen(t *testing.T, dir string) *Storage {
	t.Helper()
	s, err := OpenStorage(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestStorageRecovery(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	hs := HardState{Term: 3, Vote: "b", Commit: 4}
	if err := s.Save("g1", &hs, nil, ents(2, 1, 5)); err != nil {
		t.Fatal(err)
	}
	if err := s.Save("g2", &HardState{Term: 1}, nil, ents(1, 1, 2)); err != nil {
		t.Fatal(err)
	}
	// A new leader overwrites 4 and 5 with entries of term 3.
	if err := s.Save("g1", nil, nil, ents(3, 4, 4)); err != nil {
		t.Fatal(err)
	}
	s.Close()

	s = mustOpen(t, dir)
	defer s.Close()
	gotHS, snap, es := s.Load("g1")
	if gotHS != hs || snap != nil || !slices.Equal(indexes(es), []uint64{1, 2, 3, 4}) || es[3].Term != 3 || string(es[3].Data) != "e3-4" {
		t.Fatalf("g1: %v %v %v", gotHS, snap, es)
	}
	if !slices.Equal(s.Groups(), []string{"g1", "g2"}) {
		t.Fatal(s.Groups())
	}
}

func TestStorageTornTail(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	_ = s.Save("g", &HardState{Term: 1}, nil, ents(1, 1, 3))
	s.Close()
	segs, _ := filepath.Glob(filepath.Join(dir, "wal", "*.wal"))
	last := segs[len(segs)-1]
	f, _ := os.OpenFile(last, os.O_APPEND|os.O_WRONLY, 0)
	_, _ = f.Write([]byte{200, 0, 0, 0, 1, 2, 3, 4, 5})
	f.Close()
	s = mustOpen(t, dir)
	_, _, es := s.Load("g")
	if len(es) != 3 {
		t.Fatalf("lost entries: %v", es)
	}
	// What follows the truncated tail is readable again.
	_ = s.Save("g", nil, nil, ents(1, 4, 4))
	s.Close()
	s = mustOpen(t, dir)
	defer s.Close()
	if _, _, es := s.Load("g"); len(es) != 4 {
		t.Fatalf("after the torn tail: %v", es)
	}
}

func TestStorageRotationAndCompaction(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	s.maxSize = 4 << 10
	data := make([]byte, 500)
	var last uint64
	for i := uint64(1); i <= 100; i++ {
		e := Entry{Index: i, Term: 1, Data: data}
		if err := s.Save("big", &HardState{Term: 1, Commit: i}, nil, []Entry{e}); err != nil {
			t.Fatal(err)
		}
		last = i
	}
	// A quiet group whose hard state is only in the first segment.
	_ = s.Save("quiet", &HardState{Term: 7, Vote: "x"}, nil, nil)
	for i := uint64(101); i <= 120; i++ {
		_ = s.Save("big", &HardState{Term: 1, Commit: i}, nil, []Entry{{Index: i, Term: 1, Data: data}})
		last = i
	}
	before, _ := filepath.Glob(filepath.Join(dir, "wal", "*.wal"))
	if err := s.Compact("big", &Snapshot{Index: 110, Term: 1, Membership: Membership{Voters: []string{"a"}}, Data: []byte("state")}); err != nil {
		t.Fatal(err)
	}
	after, _ := filepath.Glob(filepath.Join(dir, "wal", "*.wal"))
	if len(after) >= len(before) || len(after) > 3 {
		t.Fatalf("segments %d -> %d", len(before), len(after))
	}
	s.Close()
	s = mustOpen(t, dir)
	defer s.Close()
	hs, snap, es := s.Load("big")
	if hs.Commit != last || snap == nil || snap.Index != 110 || string(snap.Data) != "state" ||
		!slices.Equal(snap.Membership.Voters, []string{"a"}) || len(es) != 10 || es[0].Index != 111 {
		t.Fatalf("big: %v %v %d entries", hs, snap, len(es))
	}
	if hs, _, _ := s.Load("quiet"); hs.Term != 7 || hs.Vote != "x" {
		t.Fatalf("quiet: %v", hs)
	}
}

func TestStorageSnapshotInstall(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	_ = s.Save("g", &HardState{Term: 2, Commit: 3}, nil, ents(2, 1, 5))
	// A follower installs a snapshot from the leader, with new entries.
	snap := &Snapshot{Index: 8, Term: 3, Membership: Membership{Voters: []string{"a", "b"}}, Data: []byte("s")}
	if err := s.Save("g", &HardState{Term: 3, Commit: 8}, snap, ents(3, 9, 10)); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s = mustOpen(t, dir)
	hs, got, es := s.Load("g")
	if got == nil || got.Index != 8 || !slices.Equal(indexes(es), []uint64{9, 10}) || hs.Commit != 8 {
		t.Fatalf("%v %v %v", hs, got, es)
	}
	// A crash after the reset record but before the snapshot file: the
	// reset is undone.
	s.mu.Lock()
	s.record(recReset, "g", func(b []byte) []byte { return binary.AppendUvarint(b, 20) })
	target := s.seq
	s.mu.Unlock()
	_ = s.flush(target)
	s.Close()
	s = mustOpen(t, dir)
	defer s.Close()
	if _, got, es := s.Load("g"); got.Index != 8 || !slices.Equal(indexes(es), []uint64{9, 10}) {
		t.Fatalf("after an interrupted install: %v %v", got, es)
	}
}

func TestStorageDelete(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	_ = s.Save("q", &HardState{Term: 1}, nil, ents(1, 1, 2))
	_ = s.Compact("q", &Snapshot{Index: 1, Term: 1})
	if err := s.Delete("q"); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s = mustOpen(t, dir)
	defer s.Close()
	if len(s.Groups()) != 0 {
		t.Fatal(s.Groups())
	}
	if hs, snap, es := s.Load("q"); hs.Term != 0 || snap != nil || es != nil {
		t.Fatal("deleted group came back")
	}
}

func TestStorageConcurrentSaves(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	s.maxSize = 8 << 10
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			id := fmt.Sprintf("g%d", g)
			for i := uint64(1); i <= 200; i++ {
				if err := s.Save(id, &HardState{Term: 1, Commit: i}, nil, ents(1, i, i)); err != nil {
					t.Error(err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	s.Close()
	s = mustOpen(t, dir)
	defer s.Close()
	for g := 0; g < 8; g++ {
		hs, _, es := s.Load(fmt.Sprintf("g%d", g))
		if hs.Commit != 200 || len(es) != 200 || es[199].Index != 200 {
			t.Fatalf("g%d: %v %d entries", g, hs, len(es))
		}
	}
}
