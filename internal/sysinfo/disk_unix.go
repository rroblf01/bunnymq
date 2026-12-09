//go:build unix

package sysinfo

import "syscall"

// DiskFree returns the bytes available to unprivileged users on the file
// system holding path, or 0 if unknown.
func DiskFree(path string) uint64 {
	free, _ := DiskStat(path)
	return free
}

// DiskStat returns the bytes available to unprivileged users on the file
// system holding path, and whether they could be read.
func DiskStat(path string) (uint64, bool) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, false
	}
	return st.Bavail * uint64(st.Bsize), true
}

// MaxFDs returns the process's open file descriptor limit, or 0 if unknown.
func MaxFDs() uint64 {
	var rl syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &rl); err != nil {
		return 0
	}
	return rl.Cur
}
