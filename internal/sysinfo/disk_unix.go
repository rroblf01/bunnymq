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

// MaxFDs returns the process's open file descriptor limit, or 0 if unknown.
func MaxFDs() uint64 {
	var rl syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &rl); err != nil {
		return 0
	}
	return rl.Cur
}
