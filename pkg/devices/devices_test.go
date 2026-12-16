package devices

import (
	"os"
	"path/filepath"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// renderedKinds is what the chart renders with toJson from podDeviceMapper.partialRemediationEntityTypes: the default
// GPU kind of NVSentinel, and one more kind with a DRA entry.
const renderedKinds = `{
  "ACCEL": {"devices": [{"deviceClasses": ["accel.example.com"], "driver": "accel.example.com",
    "entityValueAttribute": "serial"}]},
  "GPU": {"devices": [
    {"resourceNames": ["nvidia.com/gpu", "nvidia.com/pgpu", "nvidia.com/gpu.shared"], "replicaSeparator": "::"},
    {"deviceClasses": ["gpu.nvidia.com"], "driver": "gpu.nvidia.com", "entityValueAttribute": "uuid"}
  ]}
}`

// writeKinds writes content to a file of a temporary directory, and returns its path.
func writeKinds(content string) string {
	path := filepath.Join(GinkgoT().TempDir(), "devices.json")
	Expect(os.WriteFile(path, []byte(content), 0o600)).To(Succeed())

	return path
}

var _ = Describe("Load", func() {
	// NVSentinel: node-drainer/pkg/config/partial_remediation_test.go: TestLoadTomlConfigFromString_PartialRemediationEntityTypes/absent key is rejected
	// The drainer differs on purpose: Load documents that an empty path gives no kind, so a drainer with no device
	// configuration drains the whole node for the failure of a device.
	It("gives no kind for an empty path", func() {
		kinds, err := Load("")
		Expect(err).NotTo(HaveOccurred())
		Expect(kinds).To(BeEmpty())
	})

	// NVSentinel: node-drainer/pkg/config/partial_remediation_test.go: TestLoadTomlConfigFromString_PartialRemediationEntityTypes/rendered map is decoded
	It("decodes the kinds that the chart renders", func() {
		kinds, err := Load(writeKinds(renderedKinds))
		Expect(err).NotTo(HaveOccurred())
		Expect(kinds).To(Equal(Kinds{
			"ACCEL": {Devices: []Device{{
				Driver: "accel.example.com", DeviceClasses: []string{"accel.example.com"},
				EntityValueAttribute: "serial",
			}}},
			"GPU": {Devices: []Device{
				{
					ResourceNames:    []string{"nvidia.com/gpu", "nvidia.com/pgpu", "nvidia.com/gpu.shared"},
					ReplicaSeparator: "::",
				},
				{Driver: "gpu.nvidia.com", DeviceClasses: []string{"gpu.nvidia.com"}, EntityValueAttribute: "uuid"},
			}},
		}))
		Expect(kinds.Names()).To(Equal([]string{"ACCEL", "GPU"}))
		Expect(kinds["GPU"].AnnotationKeys()).To(Equal(
			[]string{"nvidia.com/gpu", "nvidia.com/pgpu", "nvidia.com/gpu.shared", "gpu.nvidia.com"}))
		driver, ok := kinds["GPU"].DriverForDeviceClass("gpu.nvidia.com")
		Expect(ok).To(BeTrue())
		Expect(driver).To(Equal("gpu.nvidia.com"))
	})

	// NVSentinel: node-drainer/pkg/config/partial_remediation_test.go: TestLoadTomlConfigFromString_PartialRemediationEntityTypes/empty table configures no entity type
	It("configures no kind for an empty object", func() {
		kinds, err := Load(writeKinds("{}"))
		Expect(err).NotTo(HaveOccurred())
		Expect(kinds).To(BeEmpty())
	})

	// NVSentinel: node-drainer/pkg/config/partial_remediation_test.go: TestLoadTomlConfigFromString_PartialRemediationEntityTypes/invalid entry is rejected
	It("rejects an entry with both resource names and a driver, and names it", func() {
		_, err := Load(writeKinds(`{"ACCEL": {"devices": [
			{"resourceNames": ["example.com/accel"], "driver": "accel.example.com"}]}}`))
		Expect(err).To(MatchError(ContainSubstring("device kind ACCEL, devices[0]")))
	})
})
