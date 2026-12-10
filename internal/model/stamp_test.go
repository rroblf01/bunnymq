package model

import (
	"testing"
	"time"
	"unsafe"
)

func TestEntrySize(t *testing.T) {
	if n := unsafe.Sizeof(Entry{}); n > 64 {
		t.Fatalf("Entry is %d bytes; keep it at 64 or less, a queue holds one per message", n)
	}
}

func TestStamp(t *testing.T) {
	if !StampOf(time.Time{}).IsZero() || !Stamp(0).Time().IsZero() {
		t.Fatal("zero time and zero stamp must convert to each other")
	}
	now := time.Now()
	s := StampOf(now)
	if !s.Time().Equal(now) || !s.Add(time.Second).After(s) || !s.Before(s.Add(1)) {
		t.Fatalf("stamp arithmetic: %v", s)
	}
}
