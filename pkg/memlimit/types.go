package memlimit

import (
	"time"
)

const (
	// Ratio is the part of the memory limit of the cgroup that the soft memory limit takes.
	Ratio = 0.9

	// CgroupRoot is the mount point of the cgroup file system in a container.
	CgroupRoot = "/sys/fs/cgroup"

	// Interval is the time between two reads of the memory limit of the cgroup.
	Interval = 30 * time.Second

	// v1Unlimited is the lowest value of memory.limit_in_bytes of cgroup v1 that means no limit.
	v1Unlimited = int64(1) << 62
)
