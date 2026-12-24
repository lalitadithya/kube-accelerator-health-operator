package memlimit

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"k8s.io/klog/v2"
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

// Start sets the soft memory limit from the cgroup under root now and after each interval, unless GOMEMLIMIT is set.
func Start(ctx context.Context, root string, interval time.Duration) {
	logger := klog.FromContext(ctx)

	if value, ok := os.LookupEnv("GOMEMLIMIT"); ok {
		logger.Info("Kept the soft memory limit of the environment", "GOMEMLIMIT", value)

		return
	}

	last := update(logger, root, -1)

	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				last = update(logger, root, last)
			}
		}
	}()
}

// update sets the soft memory limit when the limit of the cgroup under root is not last, and returns the limit.
func update(logger klog.Logger, root string, last int64) int64 {
	limit, err := Limit(root)
	if err != nil {
		logger.Error(err, "Failed to read the memory limit of the cgroup")

		return last
	}

	if limit == last {
		return last
	}

	if limit == 0 {
		debug.SetMemoryLimit(math.MaxInt64)
		logger.Info("Set no soft memory limit: the cgroup has no memory limit")

		return limit
	}

	softLimit := int64(float64(limit) * Ratio)
	debug.SetMemoryLimit(softLimit)
	logger.Info("Set the soft memory limit below the memory limit of the cgroup", "limit", limit, "softLimit", softLimit)

	return limit
}

// Limit returns the memory limit in bytes of the cgroup under root, version 2 or 1, or 0 for no limit.
func Limit(root string) (int64, error) {
	data, err := os.ReadFile(filepath.Join(root, "memory.max"))
	if errors.Is(err, fs.ErrNotExist) {
		data, err = os.ReadFile(filepath.Join(root, "memory", "memory.limit_in_bytes"))
	}

	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}

	if err != nil {
		return 0, fmt.Errorf("failed to read the memory limit of the cgroup: %w", err)
	}

	value := strings.TrimSpace(string(data))
	if value == "max" {
		return 0, nil
	}

	limit, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("failed to parse the memory limit %q: %w", value, err)
	}

	if limit >= v1Unlimited {
		return 0, nil
	}

	return limit, nil
}
