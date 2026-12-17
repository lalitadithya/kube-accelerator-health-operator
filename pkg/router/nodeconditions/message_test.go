package nodeconditions

import (
	"fmt"
	"strings"
	"unicode/utf8"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// Parts of a message for the specs of fit: 30 bytes each.
var (
	a30 = strings.Repeat("a", 30)
	b30 = strings.Repeat("b", 30)
	c30 = strings.Repeat("c", 30)
)

// gpuImpacts returns the impacts of count GPUs, each with a long reason, as a GPU storm on a large node.
func gpuImpacts(count int) []v1alpha1.Impact {
	impacts := make([]v1alpha1.Impact, 0, count)
	for i := range count {
		impacts = append(impacts, gpuImpact(fmt.Sprintf("gpu-%02d-8614c5d9-371d-1d8a-9bab-78d043442700", i),
			doubleBitECC, "XID48"))
	}

	return impacts
}

var _ = Describe("The message limit", func() {
	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_platform_connector_test.go: TestTruncateConditionMessage
	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events_truncation_test.go: TestTruncateConditionMessage_KeepsEveryEntryMatchable
	// NVSentinel cuts the text of each event, and then the last entry, so that a recovery event still finds each fault
	// in the message. The controller never reads the message back: it keeps whole entities, and counts the others.
	It("keeps the first entities whole within 1024 bytes, and counts the entities that do not fit",
		func(ctx SpecContext) {
			name := uniqueName("limit")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, openEntry(v1alpha1.IncidentTypeDeviceFailed, gpuImpacts(16)...))

			applied(ctx, newReconciler(cached, newClock()), name)

			text := conditionOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed).Message
			Expect(len(text)).To(BeNumerically("<=", MaxMessageLength))
			Expect(text).To(HavePrefix(message(openEntry(v1alpha1.IncidentTypeDeviceFailed, gpuImpacts(1)...))))
			Expect(text).To(MatchRegexp(`; GPU gpu-\d\d-[^;]+ \(recovery: COMPONENT_RESET\); \d+ more in the Incident$`))

			kept := strings.Count(text, "GPU gpu-")
			Expect(text).To(HaveSuffix(fmt.Sprintf("; %d more in the Incident", 16-kept)))
		})

	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestUpdateOnChange_SaturatedMessageIsStillARepeat
	It("writes nothing again for an Incident at the limit that does not change", func(ctx SpecContext) {
		name := uniqueName("saturated")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, openEntry(v1alpha1.IncidentTypeDeviceFailed, gpuImpacts(16)...))
		var counted writes
		r := newReconciler(countWrites(cached, &counted), newClock())
		applied(ctx, r, name)

		pass(ctx, r, name)
		pass(ctx, r, name)

		Expect(counted.nodes.Load()).To(BeEquivalentTo(1))
	})

	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_platform_connector_test.go: TestTruncateConditionMessage_EntityIdentifierPreservation
	// NVSentinel issue #1009: one event longer than the limit left only ";..." in the condition.
	It("cuts an entity that alone does not fit at a rune boundary, and never writes an empty message",
		func(ctx SpecContext) {
			name := uniqueName("one-long")
			node := createNode(ctx, name)
			reasons := make([]string, 0, 200)
			for i := range 200 {
				reasons = append(reasons, fmt.Sprintf("Ünïcödé%03d", i))
			}

			createIncident(ctx, name, node.UID, openEntry(v1alpha1.IncidentTypeDeviceFailed,
				gpuImpact("gpu-0", reasons...), gpuImpact("gpu-1", doubleBitECC)))

			applied(ctx, newReconciler(cached, newClock()), name)

			text := conditionOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed).Message
			Expect(len(text)).To(BeNumerically("<=", MaxMessageLength))
			Expect(utf8.ValidString(text)).To(BeTrue())
			Expect(text).To(And(HavePrefix("GPU gpu-0: Ünïcödé000, "), HaveSuffix("...; 1 more in the Incident")))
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

	DescribeTable("describes each impact of an entry",
		func(impact v1alpha1.Impact, want string) {
			Expect(message(v1alpha1.IncidentEntry{Impact: []v1alpha1.Impact{impact}})).To(Equal(want))
		},
		Entry("a GPU with a reason and a recovery", gpuImpact("gpu-0", "XID79"), "GPU gpu-0: XID79 (recovery: COMPONENT_RESET)"),
		Entry("a node with two reasons", nodeImpact("node-1", fellOffBus, "XID48"),
			"Node node-1: DeviceFellOffBus, XID48 (recovery: REBOOT)"),
		Entry("no reason", v1alpha1.Impact{Selector: v1alpha1.EntitySelector{Kind: "GPU", Match: "gpu-0"}}, "GPU gpu-0"),
		Entry("no match", v1alpha1.Impact{Selector: v1alpha1.EntitySelector{Kind: "NIC"}, Reasons: []string{"LinkDown"}},
			"NIC: LinkDown"),
		Entry("a recovery step with no action", v1alpha1.Impact{
			Selector:       v1alpha1.EntitySelector{Kind: "GPU", Match: "gpu-0"},
			RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNone}}, Reasons: []string{"XID13"}},
			"GPU gpu-0: XID13"),
	)
})
