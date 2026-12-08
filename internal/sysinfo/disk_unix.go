//go:build unix

package sysinfo

import "syscall"

// DiskFree returns the bytes available to unprivileged users on the file
// system holding path, or 0 if unknown.
func DiskFree(path string) uint64 {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0
	}
	return st.Bavail * uint64(st.Bsize)
}
