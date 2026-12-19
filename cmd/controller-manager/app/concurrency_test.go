package app_test

import (
	"os/exec"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gexec"
)

// workerMetric is the number of the concurrent passes of a controller, which controller-runtime sets when the
// controller starts.
const workerMetric = "controller_runtime_max_concurrent_reconciles"

var _ = Describe("The concurrent passes of a controller", func() {
	It("are one by default, and --concurrent-reconciles sets them", func() {
		flags := []string{"--controller=ttl", "--leader-elect-resource-namespace=" + leaseNamespace}

		byDefault := startReplica(append(flags, "--leader-elect-resource-name=ttl-concurrency-default")...)
		Eventually(byDefault.metric).WithArguments(workerMetric, ttlController).Should(Equal(1.0))
		byDefault.stop()

		four := startReplica(append(flags, "--leader-elect-resource-name=ttl-concurrency",
			"--concurrent-reconciles=4")...)
		Eventually(four.metric).WithArguments(workerMetric, ttlController).Should(Equal(4.0))
	})

	// The chart sets the flag for each controller, so a wrong value of the chart stops the start with the error.
	DescribeTable("refuse a value above one for the controllers whose passes are not safe at the same time",
		func(message string, flags ...string) {
			flags = append(flags, "--kubeconfig="+kubeconfig, "--leader-elect-resource-namespace="+leaseNamespace,
				"--concurrent-reconciles=2")
			session, err := gexec.Start(exec.Command(binary, flags...), GinkgoWriter, GinkgoWriter)
			Expect(err).NotTo(HaveOccurred())

			Eventually(session).WithTimeout(time.Minute).Should(gexec.Exit(1))
			Expect(string(session.Err.Contents())).To(ContainSubstring(message))
		},
		Entry("the quarantine controller", "--concurrent-reconciles must be 1 for the quarantine controller, got 2",
			"--controller=quarantine"),
		Entry("the lifecycle controller", "--concurrent-reconciles must be 1 for the lifecycle controller, got 2",
			"--controller=lifecycle", "--test-namespace=default"),
	)
})
