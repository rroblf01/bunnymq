package raft

import "fmt"

// raftLog holds the entries after the last snapshot, the commit and apply
// positions, and which entries still have to be persisted.
type raftLog struct {
	snap    *Snapshot // the last snapshot, or nil
	entries []Entry   // entries[i].Index == firstIndex()+i
	commit  uint64
	applied uint64
	// unstable is the first index not handed to the caller to persist.
	unstable uint64
	// pendingSnap is a received snapshot not yet handed to the caller.
	pendingSnap *Snapshot
	// The data of the entries before dataFrom (applied ones; membership
	// changes excepted) was dropped from memory: load reads it back from
	// storage. dataBytes is the data the entries still hold.
	dataFrom  uint64
	dataBytes int
	load      func(lo, hi uint64, maxBytes int) ([]Entry, error)
}

func (l *raftLog) snapIndex() uint64 {
	if l.snap == nil {
		return 0
	}
	return l.snap.Index
}

func (l *raftLog) snapTerm() uint64 {
	if l.snap == nil {
		return 0
	}
	return l.snap.Term
}

func (l *raftLog) firstIndex() uint64 { return l.snapIndex() + 1 }

func (l *raftLog) lastIndex() uint64 { return l.snapIndex() + uint64(len(l.entries)) }

func (l *raftLog) lastTerm() uint64 {
	t, _ := l.term(l.lastIndex())
	return t
}

// term returns the term of the entry at i, and false when it was compacted
// or does not exist yet.
func (l *raftLog) term(i uint64) (uint64, bool) {
	if i == l.snapIndex() {
		return l.snapTerm(), true
	}
	if i < l.firstIndex() || i > l.lastIndex() {
		return 0, false
	}
	return l.entries[i-l.firstIndex()].Term, true
}

func (l *raftLog) matchTerm(i, t uint64) bool {
	got, ok := l.term(i)
	return ok && got == t
}

// isUpToDate reports whether a log ending at (index, term) is at least as
// up to date as this one.
func (l *raftLog) isUpToDate(index, term uint64) bool {
	return term > l.lastTerm() || (term == l.lastTerm() && index >= l.lastIndex())
}

// slice returns the entries in [lo, hi), at most maxBytes of data but at
// least one entry.
func (l *raftLog) slice(lo, hi uint64, maxBytes int) []Entry {
	if lo < l.firstIndex() || lo >= hi {
		return nil
	}
	if hi > l.lastIndex()+1 {
		hi = l.lastIndex() + 1
	}
	if lo < l.dataFrom {
		return l.loadSlice(lo, min(hi, l.dataFrom), maxBytes)
	}
	src := l.entries[lo-l.firstIndex() : hi-l.firstIndex()]
	size, n := 0, 0
	for n < len(src) {
		size += len(src[n].Data) + 32
		if n > 0 && maxBytes > 0 && size > maxBytes {
			break
		}
		n++
	}
	return append([]Entry(nil), src[:n]...)
}

// loadSlice reads entries whose data was dropped back from storage, and
// returns them only if they are the log's own: nil otherwise, as when the
// read fails, which the caller retries later.
func (l *raftLog) loadSlice(lo, hi uint64, maxBytes int) []Entry {
	if l.load == nil {
		return nil
	}
	ents, err := l.load(lo, hi, maxBytes)
	if err != nil || len(ents) == 0 || ents[0].Index != lo {
		return nil
	}
	for i, e := range ents {
		if e.Index != lo+uint64(i) || e.Index >= hi || !l.matchTerm(e.Index, e.Term) {
			return nil
		}
	}
	return ents
}

// dropData frees the data of the entries up to index, which must be
// applied: storage keeps them, and slice reads them back if needed.
func (l *raftLog) dropData(index uint64) {
	if l.load == nil {
		return
	}
	index = min(index, l.applied, l.lastIndex())
	for i := max(l.dataFrom, l.firstIndex()); i <= index; i++ {
		e := &l.entries[i-l.firstIndex()]
		if e.Type != EntryMembership {
			l.dataBytes -= len(e.Data)
			e.Data = nil
		}
	}
	l.dataFrom = max(l.dataFrom, index+1)
}

// dataSize adds up the data of entries, as dataBytes counts it.
func dataSize(ents []Entry) int {
	n := 0
	for _, e := range ents {
		n += len(e.Data)
	}
	return n
}

// append adds entries, truncating any conflicting suffix. It returns the
// first index that was replaced or added, or 0 when nothing changed.
func (l *raftLog) append(ents []Entry) uint64 {
	for i, e := range ents {
		if e.Index <= l.snapIndex() {
			continue
		}
		t, ok := l.term(e.Index)
		if ok && t == e.Term {
			continue
		}
		if ok {
			if e.Index <= l.commit {
				panic(fmt.Sprintf("raft: entry %d conflicts with the committed log", e.Index))
			}
			l.dataBytes -= dataSize(l.entries[e.Index-l.firstIndex():])
			l.entries = l.entries[:e.Index-l.firstIndex()]
		} else if e.Index != l.lastIndex()+1 {
			panic(fmt.Sprintf("raft: gap appending entry %d after %d", e.Index, l.lastIndex()))
		}
		l.entries = append(l.entries, ents[i:]...)
		l.dataBytes += dataSize(ents[i:])
		l.unstable = min(l.unstable, e.Index)
		return e.Index
	}
	return 0
}

func (l *raftLog) commitTo(i uint64) bool {
	if i > l.commit {
		if i > l.lastIndex() {
			panic(fmt.Sprintf("raft: commit %d beyond the last index %d", i, l.lastIndex()))
		}
		l.commit = i
		return true
	}
	return false
}

// restore replaces the log with a snapshot.
func (l *raftLog) restore(s *Snapshot) {
	l.snap = s
	l.entries = nil
	l.dataBytes, l.dataFrom = 0, 0
	l.commit = s.Index
	l.applied = s.Index
	l.unstable = s.Index + 1
	l.pendingSnap = s
}

// compact drops the entries up to a snapshot taken at s.Index.
func (l *raftLog) compact(s *Snapshot) {
	if s.Index <= l.snapIndex() {
		return
	}
	if s.Index > l.applied {
		panic(fmt.Sprintf("raft: snapshot %d beyond the applied index %d", s.Index, l.applied))
	}
	l.dataBytes -= dataSize(l.entries[:s.Index-l.snapIndex()])
	l.entries = append([]Entry(nil), l.entries[s.Index-l.snapIndex():]...)
	l.snap = s
}
