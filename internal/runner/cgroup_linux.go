package runner

import "syscall"

// cgroup2Magic is CGROUP2_SUPER_MAGIC of statfs(2).
const cgroup2Magic = 0x63677270

// cgroupOnly answers the directory where a cgroup v2 file system is there, else nothing (B148): an image may bring a
// volume that the runtime mounts in the place of the cgroup, with files of its own.
func cgroupOnly(directory string) string {
	var stat syscall.Statfs_t
	if syscall.Statfs(directory, &stat) != nil || int64(stat.Type) != cgroup2Magic { //nolint:unconvert // Type's width differs between architectures
		return ""
	}
	return directory
}
