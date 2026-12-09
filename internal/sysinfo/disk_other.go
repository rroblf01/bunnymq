//go:build !unix

package sysinfo

// DiskFree is not implemented on this platform.
func DiskFree(string) uint64 { return 0 }

// DiskStat is not implemented on this platform.
func DiskStat(string) (uint64, bool) { return 0, false }

// MaxFDs is not implemented on this platform.
func MaxFDs() uint64 { return 0 }
