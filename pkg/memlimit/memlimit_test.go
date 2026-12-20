package memlimit

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"runtime/debug"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// cgroupRoot returns a directory with the file name of a cgroup, with value, below the directory dir.
func cgroupRoot(dir, name, value string) string {
	GinkgoHelper()

	root := GinkgoT().TempDir()
	Expect(os.MkdirAll(filepath.Join(root, dir), 0o755)).To(Succeed())
	Expect(os.WriteFile(filepath.Join(root, dir, name), []byte(value+"\n"), 0o600)).To(Succeed())

	return root
}

// softLimit returns the soft memory limit of the Go runtime.
func softLimit() int64 {
	return debug.SetMemoryLimit(-1)
}

var _ = Describe("The memory limit of the cgroup", func() {
	DescribeTable("is the limit of cgroup version 2 or 1, or 0 for no limit",
		func(dir, name, value string, want int64) {
			Expect(Limit(cgroupRoot(dir, name, value))).To(Equal(want))
		},
		Entry("a limit of version 2", "", "memory.max", "1073741824", int64(1073741824)),
		Entry("no limit of version 2", "", "memory.max", "max", int64(0)),
		Entry("a limit of version 1", "memory", "memory.limit_in_bytes", "536870912", int64(536870912)),
		Entry("no limit of version 1", "memory", "memory.limit_in_bytes", "9223372036854771712", int64(0)),
		Entry("no cgroup file", "", "other", "1", int64(0)),
	)

	It("is an error when the file has no number", func() {
		_, err := Limit(cgroupRoot("", "memory.max", "lots"))
		Expect(err).To(HaveOccurred())
	})
})

var _ = Describe("The soft memory limit", func() {
	BeforeEach(func() {
		DeferCleanup(debug.SetMemoryLimit, softLimit())
	})

	It("is 90% of the limit of the cgroup, and follows a resize of the container", func(ctx SpecContext) {
		root := cgroupRoot("", "memory.max", "1000000000")

		startCtx, cancel := context.WithCancel(ctx)
		DeferCleanup(cancel)

		Start(startCtx, root, 10*time.Millisecond)
		Expect(softLimit()).To(Equal(int64(900000000)))

		Expect(os.WriteFile(filepath.Join(root, "memory.max"), []byte("2000000000\n"), 0o600)).To(Succeed())
		Eventually(softLimit).Should(Equal(int64(1800000000)))

		Expect(os.WriteFile(filepath.Join(root, "memory.max"), []byte("max\n"), 0o600)).To(Succeed())
		Eventually(softLimit).Should(Equal(int64(math.MaxInt64)))
	})

	It("stays as GOMEMLIMIT sets it", func(ctx SpecContext) {
		GinkgoT().Setenv("GOMEMLIMIT", "123MiB")
		before := softLimit()

		Start(ctx, cgroupRoot("", "memory.max", "1000000000"), 10*time.Millisecond)
		Consistently(softLimit).WithTimeout(100 * time.Millisecond).Should(Equal(before))
	})
})
