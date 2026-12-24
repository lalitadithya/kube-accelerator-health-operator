package auditfile

import (
	"context"
	"os"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"golang.org/x/sys/unix"
)

// maxAgeDays is the max age of the audit files of the specs.
const maxAgeDays = 30

// oldTime is a time before the max age.
var oldTime = time.Now().AddDate(0, 0, -(maxAgeDays + 1))

// writeOld writes the file name of folder with a time before the max age.
func writeOld(folder, name string) {
	GinkgoHelper()

	file := filepath.Join(folder, name)
	Expect(os.WriteFile(file, []byte("{}\n"), 0o600)).To(Succeed())
	Expect(os.Chtimes(file, oldTime, oldTime)).To(Succeed())
}

// expectRemoved waits until the file name of folder is gone.
func expectRemoved(folder, name string) {
	GinkgoHelper()

	Eventually(func() error {
		_, err := os.Stat(filepath.Join(folder, name))

		return err
	}).WithTimeout(10 * time.Second).Should(MatchError(os.ErrNotExist))
}

// holdLock takes the lock of the audit file of pod in folder as the process of a running pod does, until the spec ends.
func holdLock(folder, pod string) {
	GinkgoHelper()

	file, err := os.OpenFile(filepath.Join(folder, pod+lockSuffix), os.O_CREATE|os.O_RDONLY, 0o600)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(file.Close)

	Expect(unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB)).To(Succeed())
	Expect(os.Chtimes(file.Name(), oldTime, oldTime)).To(Succeed())
}

var _ = Describe("The audit files of a folder that pods share", func() {
	It("keeps the idle audit file of a pod that holds its lock, and removes the old files of a gone pod",
		func() {
			folder := GinkgoT().TempDir()
			holdLock(folder, "apiserver-live")
			writeOld(folder, "apiserver-live.log")
			writeOld(folder, "apiserver-gone.log")
			writeOld(folder, "apiserver-gone-2026-11-01T10-00-00.000.log.gz")
			writeOld(folder, "apiserver-gone.lock")

			Expect(Prune(filepath.Join(folder, "apiserver-new.log"), maxAgeDays)).To(Succeed())

			entries, err := os.ReadDir(folder)
			Expect(err).NotTo(HaveOccurred())

			var names []string
			for _, entry := range entries {
				names = append(names, entry.Name())
			}

			Expect(names).To(ConsistOf("apiserver-live.lock", "apiserver-live.log"))
		})

	It("removes an old file of a gone pod at each period, not only at the start", func(ctx SpecContext) {
		folder := GinkgoT().TempDir()
		writeOld(folder, "apiserver-first.log")

		pruneCtx, stop := context.WithCancel(ctx)
		DeferCleanup(stop)

		go PruneEvery(pruneCtx, filepath.Join(folder, "apiserver-new.log"), maxAgeDays, 100*time.Millisecond)

		expectRemoved(folder, "apiserver-first.log")
		writeOld(folder, "apiserver-second.log")
		expectRemoved(folder, "apiserver-second.log")
	})

	It("refuses the lock of an audit file that another process holds", func() {
		folder := GinkgoT().TempDir()
		holdLock(folder, "apiserver-twin")

		err := Lock(filepath.Join(folder, "apiserver-twin.log"))
		Expect(err).To(MatchError(ContainSubstring("another process writes the audit file")))
	})
})
