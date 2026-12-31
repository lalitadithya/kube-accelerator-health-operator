//go:build e2e

package flows

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// flowLabel is the node label of a flow: the rules of a flow select only the nodes with the name of the flow.
const flowLabel = framework.TestLabelPrefix + "flow"

// tableMediaType is the media type of the table of kubectl get.
const tableMediaType = "application/json;as=Table;g=meta.k8s.io;v=v1"

// quarantineTaint is the taint of the quarantine of the flows.
var quarantineTaint = corev1.Taint{
	Key:    "AggregatedNodeHealth",
	Value:  "False",
	Effect: corev1.TaintEffectNoSchedule,
}

// selectFlowNodes returns count clean nodes of the pool with the label of the flow, and cleans them after the flow.
func selectFlowNodes(ctx context.Context, flow string, pool framework.Pool, count int) []string {
	GinkgoHelper()

	names := f.SelectNodes(ctx, pool, count)
	for _, name := range names {
		Expect(f.SetNodeLabels(ctx, name, map[string]string{flowLabel: flow})).To(Succeed())
	}

	return names
}

// createFlowNamespace creates the namespace e2e-<flow>-<name>-<5 characters>, which the drain rules of the flow select.
func createFlowNamespace(ctx context.Context, flow, name string) string {
	GinkgoHelper()

	return f.CreateNamespace(ctx, flowNamespacePrefix(flow)+name)
}

// flowNamespacePrefix returns the prefix of the namespaces of the pods of the flow.
func flowNamespacePrefix(flow string) string {
	return "e2e-" + flow + "-"
}

// flowNode returns the Node rule that selects the nodes of the flow, and no node with no label of a flow.
func flowNode(flow string) incidentv1alpha1.Rule {
	return incidentv1alpha1.Rule{
		Kind: incidentv1alpha1.RuleKindNode,
		Expression: fmt.Sprintf(
			"'%s' in node.metadata.labels && node.metadata.labels['%s'] == '%s'",
			flowLabel,
			flowLabel,
			flow,
		),
	}
}

// reasonOf returns the Incident rule that selects an entry with an impact of one of the reasons.
func reasonOf(reasons ...string) incidentv1alpha1.Rule {
	quoted := make([]string, 0, len(reasons))
	for _, reason := range reasons {
		quoted = append(quoted, "'"+reason+"'")
	}

	return incidentv1alpha1.Rule{
		Kind:       incidentv1alpha1.RuleKindIncident,
		Expression: fmt.Sprintf("incident.impact.exists(i, i.reason in [%s])", strings.Join(quoted, ", ")),
	}
}

// flowMatch returns the match of a rule of the flow: a node of the flow, and an impact of one of the reasons.
func flowMatch(flow string, reasons ...string) incidentv1alpha1.Match {
	return incidentv1alpha1.Match{All: []incidentv1alpha1.Rule{flowNode(flow), reasonOf(reasons...)}}
}

// cordonAndTaint returns the quarantine policy of the flows: the cordon and quarantineTaint.
func cordonAndTaint() *incidentv1alpha1.QuarantinePolicy {
	return &incidentv1alpha1.QuarantinePolicy{
		Enabled: true,
		Cordon:  &incidentv1alpha1.Cordon{Enabled: true},
		Taint:   &quarantineTaint,
	}
}

// waitForQuarantine waits until the node has the cordon and quarantineTaint, and Quarantined is True and Succeeded.
func waitForQuarantine(ctx context.Context, nodeName string) {
	GinkgoHelper()

	Eventually(ctx, func(g Gomega) {
		node, err := f.GetNode(ctx, nodeName)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(node.Spec.Unschedulable).To(BeTrue(), "the node %s is not cordoned", nodeName)
		g.Expect(node.Spec.Taints).To(ContainElement(And(
			HaveField("Key", quarantineTaint.Key),
			HaveField("Value", quarantineTaint.Value),
			HaveField("Effect", quarantineTaint.Effect),
		)))
	}).
		WithTimeout(framework.Timeout).
		WithPolling(framework.Interval).
		Should(Succeed())

	condition := f.WaitForCondition(
		ctx,
		nodeName,
		incidentv1alpha1.ConditionQuarantined,
		metav1.ConditionTrue,
		incidentv1alpha1.ReasonSucceeded,
	)
	Expect(condition.Message).To(Equal("Quarantined"))
}

// waitForUnquarantine waits for the delete of the Incident after the unquarantine, checks the node, and returns its last version.
func waitForUnquarantine(ctx context.Context, nodeName string, states *framework.StateRecorder) *incidentv1alpha1.Incident {
	GinkgoHelper()

	unquarantined := states.WaitForDeletion(ctx)
	quarantinedReason := incidentv1alpha1.ConditionReason(
		unquarantined.Status.Conditions,
		incidentv1alpha1.ConditionQuarantined,
	)
	Expect(quarantinedReason).To(Equal(incidentv1alpha1.ReasonUnquarantined))

	node, err := f.GetNode(ctx, nodeName)
	Expect(err).NotTo(HaveOccurred())
	Expect(node.Spec.Unschedulable).To(BeFalse(), "the release did not uncordon the node %s", nodeName)
	Expect(node.Spec.Taints).NotTo(ContainElement(HaveField("Key", quarantineTaint.Key)))

	return unquarantined
}

// drainStatus returns the drain status of the Incident of the node.
func drainStatus(ctx context.Context, nodeName string) *incidentv1alpha1.DrainStatus {
	GinkgoHelper()

	incident, err := f.GetIncident(ctx, nodeName)
	Expect(err).NotTo(HaveOccurred())
	Expect(incident.Status.Drain).NotTo(BeNil(), "the Incident %s has no drain status", nodeName)

	return incident.Status.Drain
}

// drainStart returns the start of the drain of the Incident of the node, from which the timeouts count.
func drainStart(ctx context.Context, nodeName string) time.Time {
	GinkgoHelper()

	startedAt := drainStatus(ctx, nodeName).StartedAt
	Expect(startedAt).NotTo(BeNil(), "the drain of the Incident %s has no start", nodeName)

	return startedAt.Time
}

// waitForEvent waits for an Event of the type and the reason on the object of the kind and the UID, in default.
func waitForEvent(ctx context.Context, kind string, uid types.UID, eventType, reason string) {
	GinkgoHelper()

	objectEvents := metav1.ListOptions{
		FieldSelector: "involvedObject.kind=" + kind + ",involvedObject.uid=" + string(uid),
	}

	Eventually(ctx, func(g Gomega) {
		events, err := f.Clientset.CoreV1().
			Events(metav1.NamespaceDefault).
			List(ctx, objectEvents)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(events.Items).To(ContainElement(And(
			HaveField("Type", eventType),
			HaveField("Reason", reason),
		)))
	}).
		WithTimeout(framework.Timeout).
		WithPolling(framework.Interval).
		Should(Succeed(), "the %s Event %s on the %s %s", eventType, reason, kind, uid)
}

// getTable returns the table of kubectl get for the path, through the kube-apiserver.
func getTable(ctx context.Context, path string) (*metav1.Table, error) {
	body, err := f.Clientset.Discovery().
		RESTClient().
		Get().
		AbsPath(path).
		SetHeader("Accept", tableMediaType).
		DoRaw(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get the table of %s: %w", path, err)
	}

	printed := &metav1.Table{}
	if err := json.Unmarshal(body, printed); err != nil {
		return nil, fmt.Errorf("failed to decode the table of %s: %w", path, err)
	}

	return printed, nil
}
