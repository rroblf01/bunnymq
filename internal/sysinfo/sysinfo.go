// Package sysinfo reads host resource figures (memory limit, resident memory,
// free disk) reported by the management API and the Prometheus endpoint.
package sysinfo

import (
	"os"
	"strconv"
	"strings"
)

// HighWatermark is RabbitMQ's default vm_memory_high_watermark.relative.
const HighWatermark = 0.6

// TotalMemory returns the memory available to the process: the cgroup limit
// when one is set, otherwise the host's total memory. It is 0 if unknown.
func TotalMemory() uint64 {
	if b, err := os.ReadFile("/sys/fs/cgroup/memory.max"); err == nil {
		if v, err := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64); err == nil {
			return v
		}
	}
	if b, err := os.ReadFile("/sys/fs/cgroup/memory/memory.limit_in_bytes"); err == nil {
		if v, err := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64); err == nil && v < 1<<60 {
			return v
		}
	}
	return meminfo("MemTotal:")
}

// MemoryLimit is the memory alarm threshold RabbitMQ would compute by default.
func MemoryLimit() uint64 { return uint64(float64(TotalMemory()) * HighWatermark) }

// ResidentMemory returns the process resident set size, or 0 if unknown.
func ResidentMemory() uint64 {
	b, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0
	}
	f := strings.Fields(string(b))
	if len(f) < 2 {
		return 0
	}
	pages, err := strconv.ParseUint(f[1], 10, 64)
	if err != nil {
		return 0
	}
	return pages * uint64(os.Getpagesize())
}

func meminfo(key string) uint64 {
	b, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, key) {
			f := strings.Fields(line)
			if len(f) >= 2 {
				v, _ := strconv.ParseUint(f[1], 10, 64)
				return v * 1024
			}
		}
	}
	return 0
}

// OpenFDs returns the number of open file descriptors, or 0 if unknown.
func OpenFDs() int {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return 0
	}
	return len(entries)
}
