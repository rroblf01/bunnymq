package broker

import (
	"sync/atomic"
	"testing"
	"time"
)

func TestAlarmThrottle(t *testing.T) {
	a := newAlarms()
	var blocked atomic.Bool
	if !a.Throttle(nil, &blocked, func(string) { t.Fatal("notified without alarm") }) {
		t.Fatal("throttled without alarm")
	}

	a.Set(AlarmMemory, true)
	a.Set(AlarmDisk, true)
	if got := a.Resources(); len(got) != 2 || got[0] != AlarmMemory || got[1] != AlarmDisk {
		t.Fatalf("resources %v", got)
	}
	notes := make(chan string, 2)
	done := make(chan bool)
	go func() { done <- a.Throttle(nil, &blocked, func(r string) { notes <- r }) }()
	if r := <-notes; r != "low on memory & disk" {
		t.Fatalf("reason %q", r)
	}
	a.Set(AlarmMemory, false)
	select {
	case <-done:
		t.Fatal("unblocked while the disk alarm is still in effect")
	case <-time.After(50 * time.Millisecond):
	}
	if !blocked.Load() {
		t.Fatal("not marked blocked")
	}
	a.Set(AlarmDisk, false)
	if !<-done || <-notes != "" || blocked.Load() {
		t.Fatal("not unblocked once every alarm cleared")
	}

	// A killed connection stops waiting.
	a.Set(AlarmDisk, true)
	ct := NewConnThrottle()
	res := make(chan bool)
	go func() { res <- ct.Wait(a) }()
	for !ct.Blocked() {
		time.Sleep(time.Millisecond)
	}
	ct.Kill()
	if <-res {
		t.Fatal("a killed connection kept waiting")
	}
}
