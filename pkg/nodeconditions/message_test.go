package nodeconditions

import (
	"fmt"
	"strings"
	"unicode/utf8"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// rowRemapFailure is a long reason of a GPU, near the limit of 32 characters, for the specs of the message limit.
const rowRemapFailure = "GpuDoubleBitEccRowRemapFailure"

// gpuImpacts returns the impacts of count GPUs, each with a long ID and a long reason, as a GPU storm on a large node.
func gpuImpacts(count int) []v1alpha1.Impact {
	impacts := make([]v1alpha1.Impact, 0, count)
	for i := range count {
		impacts = append(impacts, gpuImpact(fmt.Sprintf(
			"gpu-%02d-8614c5d9-371d-1d8a-9bab-78d043442700-pci-0000:3b:00.0-numa-1", i), rowRemapFailure))
	}

	return impacts
}

var _ = Describe("The message limit", func() {
	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_platform_connector_test.go: TestTruncateConditionMessage
	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events_truncation_test.go: TestTruncateConditionMessage_KeepsEveryEntryMatchable
	It("keeps the first entities whole within 1024 bytes, and counts the entities that do not fit",
		func(ctx SpecContext) {
			name := uniqueName("limit")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, deviceEntry(v1alpha1.IncidentTypeDeviceFailed,
				gpuImpacts(v1alpha1.MaxEntities)...))

			applied(ctx, newReconciler(cached, newClock()), name)

			text := conditionOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed).Message
			Expect(len(text)).To(BeNumerically("<=", MaxMessageLength))
			first := deviceEntry(v1alpha1.IncidentTypeDeviceFailed, gpuImpacts(1)...)
			Expect(text).To(HavePrefix(message(&first)))
			Expect(text).To(MatchRegexp(
				`; gpu gpu-\d\d-[^;]+ \(recovery: COMPONENT_RESET\); \d+ more in the Incident$`))

			kept := strings.Count(text, "gpu gpu-")
			Expect(text).To(HaveSuffix(fmt.Sprintf("; %d more in the Incident", v1alpha1.MaxEntities-kept)))
		})

	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_platform_connector_test.go: TestTruncateConditionMessage_EntityIdentifierPreservation
	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestK8sConnector_WithEnvtest_SpecialCharactersInMessage
	It("cuts an entity that alone does not fit at a rune boundary, and never writes an empty message",
		func(ctx SpecContext) {
			name := uniqueName("one-long")
			node := createNode(ctx, name)
			device := strings.Repeat("Ünï€€€€", 61)
			Expect(len(device)).To(BeNumerically(">", MaxMessageLength))

			createIncident(ctx, name, node.UID, deviceEntry(v1alpha1.IncidentTypeDeviceFailed,
				gpuImpact(device, doubleBitECC), gpuImpact("gpu-1", doubleBitECC)))

			applied(ctx, newReconciler(cached, newClock()), name)

			text := conditionOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed).Message
			Expect(len(text)).To(BeNumerically("<=", MaxMessageLength))
			Expect(utf8.ValidString(text)).To(BeTrue())
			Expect(text).To(And(HavePrefix("gpu Ünï€€€€Ünï€€€€"), HaveSuffix("...; 1 more in the Incident")))
		})
})
