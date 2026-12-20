// Package memlimit sets the soft memory limit of the Go runtime below the memory limit of the cgroup of the process.
//
// The soft limit is Ratio of the limit of the cgroup. The package reads the limit again after each Interval, so the
// soft limit follows a resize of the container. It reads cgroup version 2, else version 1. A cgroup with no limit
// gives no soft limit, and a GOMEMLIMIT of the environment stays as it is.
package memlimit
