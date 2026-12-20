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

// The fields of a line of /proc/net/tcp that listeningPorts reads.
const (
	// localAddressField is the local address, with the port as a hexadecimal number after the colon.
	localAddressField = 1
	// stateField is the state of the socket.
	stateField = 3
	// inodeField is the inode of the socket.
	inodeField = 9
)

// listeningPorts returns the TCP ports that the process pid listens on, from its sockets and its tables in /proc.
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

		for _, line := range strings.Split(string(data), "\n")[1:] {
			fields := strings.Fields(line)
			if len(fields) <= inodeField || fields[stateField] != tcpListen || !inodes.Has(fields[inodeField]) {
				continue
			}

			_, hexPort, _ := strings.Cut(fields[localAddressField], ":")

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

			r := startReplica("--controllers=lifecycle", "--test-namespace="+namespace.Name,
				"--leader-elect-resource-namespace="+leaseNamespace)

			Eventually(r.metric).WithArguments(leaderMetric, `name="controller-manager"`).Should(Equal(1.0))

			Expect(listeningPorts(r.session.Command.Process.Pid)).To(ConsistOf(r.metricsPort, r.healthPort))
		})
})
