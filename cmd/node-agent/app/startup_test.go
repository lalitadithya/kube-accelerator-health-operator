package app_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gexec"
)

// unreachableKubeconfig is the kubeconfig of an API server that no start reaches: the start stops before a request.
const unreachableKubeconfig = `apiVersion: v1
kind: Config
clusters:
- name: none
  cluster:
    server: https://127.0.0.1:1
contexts:
- name: none
  context:
    cluster: none
    user: none
current-context: none
users:
- name: none
  user: {}
`

// writeFile writes content to the file name of a new folder, and returns its path.
func writeFile(name, content string) string {
	GinkgoHelper()

	path := filepath.Join(GinkgoT().TempDir(), name)
	Expect(os.WriteFile(path, []byte(content), 0o600)).To(Succeed())

	return path
}

// selfSignedCA returns the PEM of a new self-signed CA certificate.
func selfSignedCA() string {
	GinkgoHelper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	Expect(err).NotTo(HaveOccurred())

	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}

	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	Expect(err).NotTo(HaveOccurred())

	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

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
	DescribeTable("ends with the exit code 1, and the error names each flag that is not valid",
		func(flags func() []string, messages []string) {
			args := append([]string{"--metrics-bind-address=0", "--health-probe-bind-address=0"}, flags()...)

			session, err := gexec.Start(exec.Command(binary, args...), GinkgoWriter, GinkgoWriter)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func() {
				session.Kill()
				Eventually(session).
					WithTimeout(time.Minute).
					Should(gexec.Exit())
			})

			Eventually(session).
				WithTimeout(time.Minute).
				Should(gexec.Exit(1))

			for _, message := range messages {
				Expect(string(session.Err.Contents())).To(ContainSubstring(message))
			}
		},
		// NVSentinel: pod-device-mapper/pkg/config/config_test.go: TestLoadPartialRemediationEntityTypes_NoPath_ReturnsError
		Entry(
			"no --device-config, no --kubelet-host and no flag of the incident relay",
			func() []string {
				return []string{"--node-name=node-a"}
			},
			[]string{
				"--device-config is required",
				"--kubelet-host is required",
				"--incident-relay-socket is required",
			},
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
			[]string{"--node-name is required"},
		),
		Entry(
			"a token file of the incident relay that does not exist",
			func() []string {
				return []string{
					"--node-name=node-a",
					deviceKinds(`{gpu: {devices: [{driver: gpu.nvidia.com, deviceClasses: [gpu.nvidia.com], ` +
						`entityValueAttribute: uuid}]}}`),
					"--kubelet-host=10.0.0.1",
					"--kubeconfig=" + writeFile("kubeconfig", unreachableKubeconfig),
					"--incident-relay-socket=" + filepath.Join(GinkgoT().TempDir(), "relay.sock"),
					"--incident-service-address=127.0.0.1:1",
					"--incident-service-ca-file=" + writeFile("ca.crt", selfSignedCA()),
					"--incident-service-token-file=" + filepath.Join(GinkgoT().TempDir(), "absent-token"),
				}
			},
			[]string{
				"failed to create the incident relay",
				"failed to read the token file of the incident gRPC API",
			},
		),
	)
})
