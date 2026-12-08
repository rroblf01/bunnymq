//go:build !unix

package sysinfo

// DiskFree is not implemented on this platform.
func DiskFree(string) uint64 { return 0 }

// MaxFDs is not implemented on this platform.
func MaxFDs() uint64 { return 0 }
