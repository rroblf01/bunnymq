package raft

import (
	"bytes"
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
	gotHS, snap, es, _ := s.Load("g1")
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
	_, _, es, _ := s.Load("g")
	if len(es) != 3 {
		t.Fatalf("lost entries: %v", es)
	}
	// What follows the truncated tail is readable again.
	_ = s.Save("g", nil, nil, ents(1, 4, 4))
	s.Close()
	s = mustOpen(t, dir)
	defer s.Close()
	if _, _, es, _ := s.Load("g"); len(es) != 4 {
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
	hs, snap, es, _ := s.Load("big")
	if hs.Commit != last || snap == nil || snap.Index != 110 || string(snap.Data) != "state" ||
		!slices.Equal(snap.Membership.Voters, []string{"a"}) || len(es) != 10 || es[0].Index != 111 {
		t.Fatalf("big: %v %v %d entries", hs, snap, len(es))
	}
	if hs, _, _, _ := s.Load("quiet"); hs.Term != 7 || hs.Vote != "x" {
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
	hs, got, es, _ := s.Load("g")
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
	if _, got, es, _ := s.Load("g"); got.Index != 8 || !slices.Equal(indexes(es), []uint64{9, 10}) {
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
	if hs, snap, es, _ := s.Load("q"); hs.Term != 0 || snap != nil || es != nil {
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
		hs, _, es, _ := s.Load(fmt.Sprintf("g%d", g))
		if hs.Commit != 200 || len(es) != 200 || es[199].Index != 200 {
			t.Fatalf("g%d: %v %d entries", g, hs, len(es))
		}
	}
}

// TestStorageReload loads a group twice in one process: the storage keeps
// no entries once a group is loaded, and reads them back from the WAL.
func TestStorageReload(t *testing.T) {
	s := mustOpen(t, t.TempDir())
	defer s.Close()
	s.maxSize = 200 // rotate often
	if err := s.Save("g", &HardState{Term: 1}, nil, ents(1, 1, 5)); err != nil {
		t.Fatal(err)
	}
	if _, _, es, err := s.Load("g"); err != nil || len(es) != 5 {
		t.Fatalf("first load: %v %v", es, err)
	}
	if n := len(s.groups["g"].ents); n != 0 {
		t.Fatalf("the storage still holds %d entries", n)
	}
	_ = s.Save("other", &HardState{Term: 1}, nil, ents(1, 1, 20))
	_ = s.Save("g", nil, nil, ents(1, 6, 10))
	// A new leader overwrites 9 and 10.
	_ = s.Save("g", &HardState{Term: 2}, nil, ents(2, 9, 10))
	if err := s.Compact("g", &Snapshot{Index: 3, Term: 1, Data: []byte("s")}); err != nil {
		t.Fatal(err)
	}
	hs, snap, es, err := s.Load("g")
	if err != nil || hs.Term != 2 || snap.Index != 3 || !slices.Equal(indexes(es), []uint64{4, 5, 6, 7, 8, 9, 10}) ||
		es[5].Term != 2 || string(es[5].Data) != "e2-9" {
		t.Fatalf("reload: %v %v %v %v", hs, snap, es, err)
	}
	// A snapshot received from the leader replaces the log.
	_ = s.Save("g", nil, &Snapshot{Index: 12, Term: 2, Data: []byte("t")}, nil)
	_ = s.Save("g", nil, nil, ents(2, 13, 14))
	if _, snap, es, err := s.Load("g"); err != nil || snap.Index != 12 || !slices.Equal(indexes(es), []uint64{13, 14}) {
		t.Fatalf("after a received snapshot: %v %v %v", snap, es, err)
	}
}

// TestStorageEntries reads ranges of a group's log back from the WAL, across
// segments, after an overwrite and a compaction, and after a restart.
func TestStorageEntries(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	s.maxSize = 300 // rotate often
	_ = s.Save("g", &HardState{Term: 1}, nil, ents(1, 1, 10))
	_, _, _, _ = s.Load("g") // running: the storage keeps no entries
	_ = s.Save("other", &HardState{Term: 1}, nil, ents(1, 1, 30))
	_ = s.Save("g", nil, nil, ents(1, 11, 20))
	_ = s.Save("g", &HardState{Term: 2}, nil, ents(2, 15, 25)) // overwrites 15..20
	check := func(s *Storage, lo, hi uint64, maxBytes int, want []uint64) {
		t.Helper()
		es, err := s.Entries("g", lo, hi, maxBytes)
		if err != nil || !slices.Equal(indexes(es), want) {
			t.Fatalf("entries [%d, %d): %v %v, want %v", lo, hi, indexes(es), err, want)
		}
		for _, e := range es {
			term := uint64(1)
			if e.Index >= 15 {
				term = 2
			}
			if e.Term != term || string(e.Data) != fmt.Sprintf("e%d-%d", term, e.Index) {
				t.Fatalf("entry %d: %+v", e.Index, e)
			}
		}
	}
	check(s, 1, 26, 0, []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25})
	check(s, 13, 17, 0, []uint64{13, 14, 15, 16})
	check(s, 13, 26, 10, []uint64{13, 14}) // "e1-13" and "e1-14" are 5 bytes each
	check(s, 20, 21, 1, []uint64{20})      // at least one entry
	if err := s.Compact("g", &Snapshot{Index: 12, Term: 1}); err != nil {
		t.Fatal(err)
	}
	check(s, 13, 16, 0, []uint64{13, 14, 15})
	if _, err := s.Entries("g", 5, 8, 0); err == nil {
		t.Fatal("read entries a snapshot covers")
	}
	s.Close()
	s = mustOpen(t, dir)
	defer s.Close()
	check(s, 13, 26, 0, []uint64{13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25})
}

// A group that starts empty keeps none of its entries in the storage's
// memory, as one loaded from the WAL does, and still reads them back.
func TestStorageNewGroupKeepsNoEntries(t *testing.T) {
	s := mustOpen(t, t.TempDir())
	if _, _, es, _ := s.Load("g"); len(es) != 0 {
		t.Fatal(es)
	}
	_ = s.Save("g", &HardState{Term: 1}, nil, ents(1, 1, 50))
	_ = s.Save("g", nil, nil, ents(1, 51, 100))
	s.mu.Lock()
	kept := len(s.groups["g"].ents)
	s.mu.Unlock()
	if kept != 0 {
		t.Fatalf("the storage keeps %d entries of a running group", kept)
	}
	es, err := s.Entries("g", 1, 101, 0)
	if err != nil || len(es) != 100 || string(es[99].Data) != "e1-100" {
		t.Fatalf("entries: %d %v", len(es), err)
	}
	// Loaded again, as a group restarted in the same process is.
	_, _, es, err = s.Load("g")
	if err != nil || len(es) != 100 {
		t.Fatalf("reload: %d %v", len(es), err)
	}
}

// Replaying a WAL whose log is far larger than memory keeps only the last
// replayBytes of entry data per group; Entries reads the rest back.
func TestStorageReplayDropsOldData(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	s.maxSize = 1 << 20
	blob := bytes.Repeat([]byte("x"), 16<<10)
	const n = 400 // 6.4 MB
	var want []Entry
	_ = s.Save("g", &HardState{Term: 1}, nil, []Entry{{Index: 1, Term: 1, Type: EntryMembership, Data: []byte("m")}})
	for i := uint64(2); i <= n; i += 10 {
		var batch []Entry
		for j := i; j < i+10 && j <= n; j++ {
			batch = append(batch, Entry{Index: j, Term: 1, Data: append([]byte(fmt.Sprintf("%06d", j)), blob...)})
		}
		want = append(want, batch...)
		if err := s.Save("g", nil, nil, batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = mustOpen(t, dir)
	defer s.Close()
	check := func(es []Entry, from uint64) {
		t.Helper()
		kept := 0
		for _, e := range es {
			kept += len(e.Data)
			if e.Index < from && e.Type != EntryMembership && e.Data != nil {
				t.Fatalf("entry %d below %d keeps its data", e.Index, from)
			}
			if e.Index >= from && e.Type != EntryMembership && len(e.Data) != 6+len(blob) {
				t.Fatalf("entry %d from %d lost its data", e.Index, from)
			}
		}
		if kept > replayBytes+len(blob) || from == 0 {
			t.Fatalf("kept %d bytes, data dropped up to %d", kept, from)
		}
	}
	_, _, es, err := s.Load("g")
	if err != nil || len(es) != n {
		t.Fatalf("load: %d entries, %v", len(es), err)
	}
	check(es, s.DataFrom("g"))
	// The dropped data is on disk.
	got, err := s.Entries("g", 2, n+1, 0)
	if err != nil || len(got) != n-1 {
		t.Fatalf("entries: %d %v", len(got), err)
	}
	for i, e := range got {
		if !bytes.Equal(e.Data, want[i].Data) {
			t.Fatalf("entry %d read back wrong", e.Index)
		}
	}
	// Loaded again by a restarted group.
	_, _, es, err = s.Load("g")
	if err != nil || len(es) != n {
		t.Fatalf("reload: %d entries, %v", len(es), err)
	}
	check(es, s.DataFrom("g"))
}

// A member restarting with a committed log far larger than its memory
// applies it in batches of at most MaxLogBytes, reading the dropped data
// back as it goes.
func TestRestartAppliesInBatches(t *testing.T) {
	const n = 300
	blob := bytes.Repeat([]byte("x"), 1<<10)
	all := make([]Entry, 0, n)
	all = append(all, Entry{Index: 1, Term: 1, Type: EntryMembership, Data: Membership{Voters: []string{"a"}}.Encode()})
	for i := uint64(2); i <= n; i++ {
		all = append(all, Entry{Index: i, Term: 1, Data: blob})
	}
	stripped := make([]Entry, len(all))
	copy(stripped, all)
	for i := range stripped {
		if stripped[i].Type != EntryMembership {
			stripped[i].Data = nil
		}
	}
	loads := 0
	r, err := New(Config{ID: "a", HardState: HardState{Term: 1, Commit: n}, Entries: stripped, DataFrom: n + 1,
		MaxLogBytes: 16 << 10, LoadEntries: func(lo, hi uint64, maxBytes int) ([]Entry, error) {
			loads++
			var out []Entry
			size := 0
			for _, e := range all[lo-1 : hi-1] {
				if len(out) > 0 && maxBytes > 0 && size+len(e.Data) > maxBytes {
					break
				}
				size += len(e.Data)
				out = append(out, e)
			}
			return out, nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	applied, batches := 0, 0
	for r.HasReady() {
		rd := r.Ready()
		size := 0
		for _, e := range rd.Committed {
			size += len(e.Data)
			if e.Type != EntryMembership && len(e.Data) != len(blob) {
				t.Fatalf("entry %d has %d bytes", e.Index, len(e.Data))
			}
		}
		if size > 2*(16<<10) {
			t.Fatalf("a batch of %d bytes", size)
		}
		applied += len(rd.Committed)
		batches++
		r.Advance(rd)
		if batches > 10*n {
			t.Fatal("not making progress")
		}
	}
	if applied != n || batches < 10 || loads == 0 {
		t.Fatalf("applied %d entries in %d batches, %d loads", applied, batches, loads)
	}
}
