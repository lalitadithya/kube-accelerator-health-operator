package app_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gexec"
)

// deviceKinds writes a DeviceConfiguration with the YAML kinds to a file, and returns the flag --device-config of it.
func deviceKinds(kinds string) string {
	GinkgoHelper()

	path := filepath.Join(GinkgoT().TempDir(), "devices.yaml")
	Expect(os.WriteFile(
		path,
		[]byte("apiVersion: accelerator-health.node.x-k8s.io/v1alpha1\n"+
			"kind: DeviceConfiguration\nspec:\n  kinds: "+kinds+"\n"),
		0o600,
	)).To(Succeed())

	return "--device-config=" + path
}

// The start of the node-agent, which stops on a flag that it cannot use.
var _ = Describe("The start of the node-agent", func() {
	DescribeTable("ends with the exit code 1, and the error names the flag that is not valid",
		func(flags func() []string, message string) {
			args := append([]string{"--metrics-bind-address=0", "--health-probe-bind-address=0"}, flags()...)

			session, err := gexec.Start(exec.Command(binary, args...), GinkgoWriter, GinkgoWriter)
			Expect(err).NotTo(HaveOccurred())

			Eventually(session).
				WithTimeout(time.Minute).
				Should(gexec.Exit(1))
			Expect(string(session.Err.Contents())).To(ContainSubstring(message))
		},
		// NVSentinel: pod-device-mapper/pkg/config/config_test.go: TestLoadPartialRemediationEntityTypes_NoPath_ReturnsError
		Entry(
			"no --device-config",
			func() []string {
				return []string{"--kubelet-host=10.0.0.1", "--node-name=node-a"}
			},
			"--device-config is required",
		),
		Entry(
			"no flag of the incident relay",
			func() []string {
				return []string{
					deviceKinds(`{gpu: {devices: [{resourceNames: [nvidia.com/gpu]}]}}`),
					"--kubelet-host=10.0.0.1",
					"--node-name=node-a",
				}
			},
			"--incident-relay-socket is required",
		),
		Entry(
			"no --kubelet-host",
			func() []string {
				return []string{
					deviceKinds(`{gpu: {devices: [{resourceNames: [nvidia.com/gpu]}]}}`),
					"--node-name=node-a",
				}
			},
			"--kubelet-host is required",
		),
		// NVSentinel: pod-device-mapper/main_test.go: TestLoadMapperConfig_DRAEntryWithoutNodeName_ReturnsError
		// NVSentinel: pod-device-mapper/pkg/mapper/devices_test.go: TestCheckNodeName_DRAEntryNeedsTheNodeName
		Entry(
			"no --node-name, for a device kind with a DRA entry",
			func() []string {
				return []string{
					deviceKinds(`{gpu: {devices: [{driver: gpu.nvidia.com, deviceClasses: [gpu.nvidia.com], ` +
						`entityValueAttribute: uuid}]}}`),
					"--kubelet-host=10.0.0.1",
				}
			},
			"--node-name is required: a device kind has a DRA entry",
		),
	)
})
