package broker

import (
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rroblf01/bunnymq/internal/sysinfo"
)

// Alarms tracks RabbitMQ's resource alarms. While one is in effect,
// connections that publish stop being read until every alarm clears, so
// publishers slow down while consumers keep draining queues.
type Alarms struct {
	mu      sync.Mutex
	memory  bool
	disk    bool
	changed chan struct{} // closed and replaced on every change
	active  atomic.Bool

	memLimit  atomic.Uint64
	diskLimit atomic.Uint64
	memUsed   atomic.Uint64
	diskFree  atomic.Uint64
	monitored atomic.Bool
	dir       string
}

func newAlarms() *Alarms { return &Alarms{changed: make(chan struct{})} }

// Alarm resources, named as in RabbitMQ.
const (
	AlarmMemory = "memory"
	AlarmDisk   = "disk"
)

// Set raises or clears an alarm.
func (a *Alarms) Set(resource string, on bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	flag := &a.memory
	if resource == AlarmDisk {
		flag = &a.disk
	}
	if *flag == on {
		return
	}
	*flag = on
	a.active.Store(a.memory || a.disk)
	close(a.changed)
	a.changed = make(chan struct{})
	if on {
		slog.Warn("resource alarm set: publishers will be blocked until it clears", "resource", resource,
			"memory_used", a.memUsed.Load(), "memory_limit", a.memLimit.Load(),
			"disk_free", a.diskFree.Load(), "disk_free_limit", a.diskLimit.Load())
	} else {
		slog.Info("resource alarm cleared", "resource", resource)
	}
}

// Active reports whether any alarm is in effect.
func (a *Alarms) Active() bool { return a.active.Load() }

// Resources lists the alarms in effect.
func (a *Alarms) Resources() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out []string
	if a.memory {
		out = append(out, AlarmMemory)
	}
	if a.disk {
		out = append(out, AlarmDisk)
	}
	return out
}

// Has reports whether the alarm for resource is in effect.
func (a *Alarms) Has(resource string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if resource == AlarmDisk {
		return a.disk
	}
	return a.memory
}

// Limits returns the memory alarm threshold and the free disk space limit.
func (a *Alarms) Limits() (memory, disk uint64) { return a.memLimit.Load(), a.diskLimit.Load() }

// SetLimits sets the thresholds the monitor checks and, when it runs,
// checks them right away. A memory limit of 0 sets the memory alarm for good,
// as vm_memory_high_watermark 0 does in RabbitMQ; math.MaxUint64 disables it.
func (a *Alarms) SetLimits(memory, disk uint64) {
	a.memLimit.Store(memory)
	a.diskLimit.Store(disk)
	if a.monitored.Load() {
		a.check(a.dir)
	}
}

// Monitored reports whether the alarm monitor is running.
func (a *Alarms) Monitored() bool { return a.monitored.Load() }

// Throttle is called by a connection's reader after it handled a publish. If
// an alarm is in effect it blocks until every alarm clears or done is closed,
// calling notify with the blocking reason ("low on memory", "low on disk")
// before waiting and with "" once unblocked; blocked is true meanwhile. It
// returns false when done was closed.
func (a *Alarms) Throttle(done <-chan struct{}, blocked *atomic.Bool, notify func(reason string)) bool {
	if !a.active.Load() {
		return true
	}
	a.mu.Lock()
	reason := blockReason(a.memory, a.disk)
	a.mu.Unlock()
	if reason == "" {
		return true
	}
	blocked.Store(true)
	defer blocked.Store(false)
	if notify != nil {
		notify(reason)
	}
	for {
		a.mu.Lock()
		on, changed := a.memory || a.disk, a.changed
		a.mu.Unlock()
		if !on {
			break
		}
		select {
		case <-changed:
		case <-done:
			return false
		}
	}
	if notify != nil {
		notify("")
	}
	return true
}

// blockReason formats the reason sent in connection.blocked, as RabbitMQ.
func blockReason(memory, disk bool) string {
	switch {
	case memory && disk:
		return "low on memory & disk"
	case memory:
		return "low on memory"
	case disk:
		return "low on disk"
	}
	return ""
}

// Like RabbitMQ's disk monitor, the checks come sooner as free space nears
// the limit: the delay is the time a fast disk would take to fill the
// margin left, between minAlarmInterval and the monitor's interval.
const (
	minAlarmInterval = 100 * time.Millisecond
	fastDiskRate     = 250 << 20 // bytes per second
)

// nextCheck returns the delay before the next check.
func (a *Alarms) nextCheck(interval time.Duration) time.Duration {
	free, limit := a.diskFree.Load(), a.diskLimit.Load()
	if free == 0 || free <= limit {
		return min(interval, minAlarmInterval*5)
	}
	d := time.Duration(float64(free-limit) / fastDiskRate * float64(time.Second))
	return max(minAlarmInterval, min(d, interval))
}

// monitor checks resident memory and free disk space until stop is closed,
// at most interval apart.
func (a *Alarms) monitor(dir string, interval time.Duration, stop <-chan struct{}) {
	t := time.NewTimer(0)
	defer t.Stop()
	for {
		select {
		case <-t.C:
		case <-stop:
			return
		}
		a.check(dir)
		t.Reset(a.nextCheck(interval))
	}
}

func (a *Alarms) check(dir string) {
	memLimit, diskLimit := a.Limits()
	if used := sysinfo.ResidentMemory(); used > 0 {
		a.memUsed.Store(used)
		a.Set(AlarmMemory, used > memLimit)
	}
	if free, ok := sysinfo.DiskStat(dir); ok {
		a.diskFree.Store(free)
		a.Set(AlarmDisk, free < diskLimit)
	}
}

// Alarms returns the broker's resource alarms.
func (b *Broker) Alarms() *Alarms { return b.alarms }

// StartAlarms starts monitoring memory and the disk holding dir against the
// given thresholds; the monitor stops when the broker closes.
func (b *Broker) StartAlarms(memoryLimit, diskFreeLimit uint64, dir string) {
	b.alarms.dir = dir
	b.alarms.SetLimits(memoryLimit, diskFreeLimit)
	b.alarms.monitored.Store(true)
	go b.alarms.monitor(dir, time.Second, b.alarmStop)
}

// ConnThrottle is the alarm state of a connection whose protocol has no
// blocked notification (STOMP, MQTT, AMQP 1.0).
type ConnThrottle struct {
	blocked atomic.Bool
	kill    chan struct{}
	once    sync.Once
}

// NewConnThrottle returns the throttle state of a new connection.
func NewConnThrottle() *ConnThrottle { return &ConnThrottle{kill: make(chan struct{})} }

// Blocked reports whether the connection is blocked by an alarm.
func (t *ConnThrottle) Blocked() bool { return t.blocked.Load() }

// Kill releases a reader blocked in Wait, when the connection is closed.
func (t *ConnThrottle) Kill() { t.once.Do(func() { close(t.kill) }) }

// Wait is called by the reader after a publish: it blocks while an alarm is
// in effect and returns false if the connection was killed meanwhile.
func (t *ConnThrottle) Wait(a *Alarms) bool { return a.Throttle(t.kill, &t.blocked, nil) }
