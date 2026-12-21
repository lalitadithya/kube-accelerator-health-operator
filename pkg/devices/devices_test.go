package devices

import (
	"fmt"
	"os"
	"path/filepath"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// renderedKinds is the JSON that the chart renders: the GPU kind of NVSentinel as gpu, and a kind with a DRA entry.
const renderedKinds = `{
  "accel": {"devices": [{"deviceClasses": ["accel.example.com"], "driver": "accel.example.com",
    "entityValueAttribute": "serial"}]},
  "gpu": {"devices": [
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
			"accel": {Devices: []Device{{
				Driver: "accel.example.com", DeviceClasses: []string{"accel.example.com"},
				EntityValueAttribute: "serial",
			}}},
			"gpu": {Devices: []Device{
				{
					ResourceNames:    []string{"nvidia.com/gpu", "nvidia.com/pgpu", "nvidia.com/gpu.shared"},
					ReplicaSeparator: "::",
				},
				{Driver: "gpu.nvidia.com", DeviceClasses: []string{"gpu.nvidia.com"}, EntityValueAttribute: "uuid"},
			}},
		}))
		Expect(kinds.Names()).To(Equal([]string{"accel", "gpu"}))
		Expect(kinds["gpu"].AnnotationKeys()).To(Equal(
			[]string{"nvidia.com/gpu", "nvidia.com/pgpu", "nvidia.com/gpu.shared", "gpu.nvidia.com"}))
		driver, ok := kinds["gpu"].DriverForDeviceClass("gpu.nvidia.com")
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
		_, err := Load(writeKinds(`{"accel": {"devices": [
			{"resourceNames": ["example.com/accel"], "driver": "accel.example.com"}]}}`))
		Expect(err).To(MatchError(ContainSubstring("device kind accel, devices[0]")))
	})
})

var _ = Describe("Kinds.Validate", func() {
	gpuDevices := Kind{Devices: []Device{{ResourceNames: []string{"nvidia.com/gpu"}}}}

	DescribeTable("accepts a kind name of lowercase letters only, as the component kind of an incident",
		func(name string, valid bool) {
			err := Kinds{name: gpuDevices}.Validate()
			if valid {
				Expect(err).NotTo(HaveOccurred())

				return
			}

			Expect(err).To(MatchError(fmt.Sprintf("the device kind %q must have lowercase letters only, as the "+
				"component kind of an incident, such as gpu", name)))
		},
		Entry("gpu", "gpu", true),
		Entry("not a name with an upper-case letter", "GPU", false),
		Entry("not a name with a digit", "gpu2", false),
		Entry("not a name with a slash", "nvidia/gpu", false),
		Entry("not the kind name of the chart of NVSentinel", "GPU_UUID", false),
		// NVSentinel: data-models/pkg/model/partial_remediation_test.go: TestPartialRemediationEntityTypesValidate/empty entity type name
		Entry("not an empty name", "", false),
	)
})
