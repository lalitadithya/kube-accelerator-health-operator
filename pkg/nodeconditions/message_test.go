package nodeconditions

import (
	"fmt"
	"strings"
	"unicode/utf8"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// The parts of a message for the specs of fit, with 30 bytes each.
var (
	// a30 is a part of 30 times the letter a.
	a30 = strings.Repeat("a", 30)
	// b30 is a part of 30 times the letter b.
	b30 = strings.Repeat("b", 30)
	// c30 is a part of 30 times the letter c.
	c30 = strings.Repeat("c", 30)
)

// rowRemapFailure is a long reason of a GPU, for the specs of the message limit.
const rowRemapFailure = "GpuDoubleBitEccErrorWithRowRemapFailureInTheFrameBufferMemory"

// gpuImpacts returns the impacts of count GPUs, each with a long reason, as a GPU storm on a large node.
func gpuImpacts(count int) []v1alpha1.Impact {
	impacts := make([]v1alpha1.Impact, 0, count)
	for i := range count {
		impacts = append(impacts, gpuImpact(fmt.Sprintf("gpu-%02d-8614c5d9-371d-1d8a-9bab-78d043442700", i),
			rowRemapFailure))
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
			Expect(text).To(MatchRegexp(`; GPU gpu-\d\d-[^;]+ \(recovery: COMPONENT_RESET\); \d+ more in the Incident$`))

			kept := strings.Count(text, "GPU gpu-")
			Expect(text).To(HaveSuffix(fmt.Sprintf("; %d more in the Incident", v1alpha1.MaxEntities-kept)))
		})

	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestUpdateOnChange_SaturatedMessageIsStillARepeat
	It("writes nothing again for an Incident at the limit that does not change", func(ctx SpecContext) {
		name := uniqueName("saturated")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, deviceEntry(v1alpha1.IncidentTypeDeviceFailed,
			gpuImpacts(v1alpha1.MaxEntities)...))
		var counted writes
		r := newReconciler(countWrites(cached, &counted), newClock())
		applied(ctx, r, name)

		pass(ctx, r, name)
		pass(ctx, r, name)

		Expect(counted.nodes.Load()).To(BeEquivalentTo(1))
	})

	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_platform_connector_test.go: TestTruncateConditionMessage_EntityIdentifierPreservation
	It("cuts an entity that alone does not fit at a rune boundary, and never writes an empty message",
		func(ctx SpecContext) {
			name := uniqueName("one-long")
			node := createNode(ctx, name)
			reason := strings.Repeat("Ünïcödé", 140)
			Expect(len(reason)).To(BeNumerically(">", MaxMessageLength))

			createIncident(ctx, name, node.UID, deviceEntry(v1alpha1.IncidentTypeDeviceFailed,
				gpuImpact("gpu-0", reason), gpuImpact("gpu-1", doubleBitECC)))

			applied(ctx, newReconciler(cached, newClock()), name)

			text := conditionOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed).Message
			Expect(len(text)).To(BeNumerically("<=", MaxMessageLength))
			Expect(utf8.ValidString(text)).To(BeTrue())
			Expect(text).To(And(HavePrefix("GPU gpu-0: ÜnïcödéÜnïcödé"), HaveSuffix("...; 1 more in the Incident")))
		})

	DescribeTable("fits the parts of a message into the limit",
		func(parts []string, limit int, want string) {
			got := fit(parts, limit)
			Expect(got).To(Equal(want))
			Expect(len(got)).To(BeNumerically("<=", limit))
		},
		Entry("all parts fit", []string{"aaaa", "bbbb"}, 10, "aaaa; bbbb"),
		Entry("no part", []string{}, 10, ""),
		Entry("the first parts fit, with the count of the others", []string{a30, b30, c30}, 90,
			a30+"; "+b30+"; 1 more in the Incident"),
		Entry("the count of the others takes the place of a part that fits alone",
			[]string{"aaaaaaaaaa", b30, c30}, 56, "aaaaaaaaaa; 2 more in the Incident"),
		Entry("one part longer than the limit", []string{"aaaaaaaaaa"}, 8, "aaaaa..."),
		Entry("a cut at a rune boundary", []string{"ééééé"}, 8, "éé..."),
		Entry("a first part that does not fit alone, with others", []string{strings.Repeat("a", 40), "bbbb"}, 30,
			"aaa...; 1 more in the Incident"),
	)

	DescribeTable("describes each open impact of an entry, or says Resolved",
		func(entry v1alpha1.IncidentEntry, want string) {
			Expect(message(&entry)).To(Equal(want))
		},
		Entry("a GPU with a reason and a recovery",
			deviceEntry(v1alpha1.IncidentTypeDeviceFailed, gpuImpact("gpu-0", "XID79")),
			"GPU gpu-0: XID79 (recovery: COMPONENT_RESET)"),
		Entry("two reasons of a node, which the selector of the entry names",
			nodeEntry(v1alpha1.IncidentTypeNodeFailed, "node-1", nodeImpact(fellOffBus), nodeImpact("XID48")),
			"Node node-1: DeviceFellOffBus (recovery: REBOOT); Node node-1: XID48 (recovery: REBOOT)"),
		Entry("no reason", deviceEntry(v1alpha1.IncidentTypeDeviceFailed, v1alpha1.Impact{
			Entity: &v1alpha1.EntitySelector{Kind: "GPU", Match: "gpu-0"}, Agent: agent}), "GPU gpu-0"),
		Entry("no match", deviceEntry(v1alpha1.IncidentTypeDeviceFailed, v1alpha1.Impact{
			Entity: &v1alpha1.EntitySelector{Kind: "NIC"}, Reason: "LinkDown", Agent: agent}), "NIC: LinkDown"),
		Entry("a recovery step with no action", deviceEntry(v1alpha1.IncidentTypeDeviceFailed, v1alpha1.Impact{
			Entity:         &v1alpha1.EntitySelector{Kind: "GPU", Match: "gpu-0"},
			RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNone}}, Reason: "XID13", Agent: agent}),
			"GPU gpu-0: XID13"),
		Entry("a resolved impact, which the message leaves out",
			deviceEntry(v1alpha1.IncidentTypeDeviceFailed, resolvedImpact(gpuImpact("gpu-0", "XID79")),
				gpuImpact("gpu-1", "XID48")),
			"GPU gpu-1: XID48 (recovery: COMPONENT_RESET)"),
		Entry("each impact resolved", resolved(nodeFailure("node-1")), "Resolved"),
	)
})
