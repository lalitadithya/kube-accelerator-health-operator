package app_test

import (
	"os/exec"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gexec"
)

// workerMetric is the number of the concurrent passes of a controller, which controller-runtime sets at its start.
const workerMetric = "controller_runtime_max_concurrent_reconciles"

// The concurrent passes of each controller, as its flag sets them.
var _ = Describe("The concurrent passes of a controller", func() {
	It("are one by default, and --<name>-concurrent-reconciles sets them for one controller only", func() {
		flags := []string{"--controllers=ttl,nodeconditions", "--leader-elect-resource-namespace=" + leaseNamespace}

		byDefault := startReplica(append(flags, "--leader-elect-resource-name=ttl-concurrency-default")...)
		Eventually(byDefault.metric).WithArguments(workerMetric, ttlController).Should(Equal(1.0))
		Eventually(byDefault.metric).WithArguments(workerMetric, `controller="node-conditions"`).Should(Equal(1.0))
		byDefault.stop()

		four := startReplica(append(flags, "--leader-elect-resource-name=ttl-concurrency",
			"--ttl-concurrent-reconciles=4")...)
		Eventually(four.metric).WithArguments(workerMetric, ttlController).Should(Equal(4.0))
		Eventually(four.metric).WithArguments(workerMetric, `controller="node-conditions"`).Should(Equal(1.0))
	})

	DescribeTable("have no flag for the controllers whose passes are not safe at the same time",
		func(flag string) {
			session, err := gexec.Start(exec.Command(binary, "--kubeconfig="+kubeconfig, flag), GinkgoWriter,
				GinkgoWriter)
			Expect(err).NotTo(HaveOccurred())

			Eventually(session).WithTimeout(time.Minute).Should(gexec.Exit(1))
			Expect(string(session.Err.Contents())).To(ContainSubstring("unknown flag: " + flag[:len(flag)-2]))
		},
		Entry("the quarantine controller", "--quarantine-concurrent-reconciles=2"),
		Entry("the lifecycle controller", "--lifecycle-concurrent-reconciles=2"),
	)
})
