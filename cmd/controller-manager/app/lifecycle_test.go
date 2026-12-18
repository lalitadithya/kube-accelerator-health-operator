package app_test

import (
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
)

// tcpListen is the state LISTEN of a socket in /proc/net/tcp.
const tcpListen = "0A"

// listeningPorts returns the TCP ports that the process pid listens on. It finds the sockets of the process in
// /proc/<pid>/fd, and their states and ports in /proc/<pid>/net/tcp and tcp6.
func listeningPorts(pid int) []int {
	GinkgoHelper()

	fds, err := os.ReadDir(fmt.Sprintf("/proc/%d/fd", pid))
	Expect(err).NotTo(HaveOccurred())

	inodes := sets.New[string]()

	for _, fd := range fds {
		target, err := os.Readlink(fmt.Sprintf("/proc/%d/fd/%s", pid, fd.Name()))
		if inode, ok := strings.CutPrefix(target, "socket:["); err == nil && ok {
			inodes.Insert(strings.TrimSuffix(inode, "]"))
		}
	}

	var ports []int

	for _, table := range []string{"tcp", "tcp6"} {
		data, err := os.ReadFile(fmt.Sprintf("/proc/%d/net/%s", pid, table))
		Expect(err).NotTo(HaveOccurred())

		// The fields of a line: sl, local_address, rem_address, st, tx_queue:rx_queue, tr:tm->when, retrnsmt, uid,
		// timeout and inode. The port is the hexadecimal number after the colon of local_address.
		for _, line := range strings.Split(string(data), "\n")[1:] {
			fields := strings.Fields(line)
			if len(fields) < 10 || fields[3] != tcpListen || !inodes.Has(fields[9]) {
				continue
			}

			_, hexPort, _ := strings.Cut(fields[1], ":")

			port, err := strconv.ParseUint(hexPort, 16, 16)
			Expect(err).NotTo(HaveOccurred())

			ports = append(ports, int(port))
		}
	}

	return ports
}

// The apiserver serves the preflight webhook of the lifecycle stage, so the lifecycle controller has no webhook server.
var _ = Describe("The lifecycle controller", func() {
	It("opens no webhook port: it listens only on the ports of its metrics and of its health checks",
		func(ctx SpecContext) {
			if runtime.GOOS != "linux" {
				Skip("the spec reads the sockets of the process in /proc")
			}

			namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "lifecycle-tests"}}
			Expect(env.Client.Create(ctx, namespace)).To(Succeed())

			r := startReplica("--controller=lifecycle", "--test-namespace="+namespace.Name,
				"--leader-elect-resource-namespace="+leaseNamespace)

			// The leader starts its controllers after the servers of the manager, such as a webhook server.
			Eventually(r.metric).WithArguments(leaderMetric, `name="lifecycle"`).Should(Equal(1.0))

			Expect(listeningPorts(r.session.Command.Process.Pid)).To(ConsistOf(r.metricsPort, r.healthPort))
		})
})
