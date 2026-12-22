package framework

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/convert"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// The defaults of [NewIncident], as the default event of the tests of NVSentinel: XID 79 and a reboot.
const (
	// DefaultReason is the reason of a GPU that fell off the bus.
	DefaultReason = "DeviceFellOffBus"
	// DefaultAction is the reboot of the node.
	DefaultAction = "REBOOT"
)

// ReporterAgent is the agent of the reports of the tests: the username of ReporterServiceAccount.
const ReporterAgent = "system:serviceaccount:" + Namespace + ":" + ReporterServiceAccount

// IncidentBuilder builds an incident of the IncidentServiceV1 API, and keeps the node of its call.
// NVSentinel: tests/helpers/healthevent.go: HealthEventTemplate
type IncidentBuilder struct {
	// node is the node of the call of the incident.
	node string
	// incident is the incident that the builder builds.
	incident *incidentv1.Incident
}

// NewIncident returns a builder of a critical failure of the node, with the defaults and one step: [DefaultAction].
// NVSentinel: tests/helpers/healthevent.go: NewHealthEvent
func NewIncident(node string) *IncidentBuilder {
	return &IncidentBuilder{node: node, incident: &incidentv1.Incident{
		Impact: []*incidentv1.Impact{{
			Scope:         incidentv1.ScopeType_NODE,
			ComponentKind: incidentv1.ComponentKindNode,
			Identifier:    &incidentv1.Impact_Name{Name: node},
		}},
		Reason: DefaultReason,
		Status: incidentv1.IncidentStatus_CRITICAL,
		RemediationLadder: []*incidentv1.RemediationStep{
			{Scope: incidentv1.ScopeType_NODE, SuggestedAction: DefaultAction},
		},
	}}
}

// WithReason sets the reason of the incident.
func (b *IncidentBuilder) WithReason(reason string) *IncidentBuilder {
	b.incident.Reason = reason
	return b
}

// Warning makes the incident a degradation, which has the status WARNING.
func (b *IncidentBuilder) Warning() *IncidentBuilder {
	b.incident.Status = incidentv1.IncidentStatus_WARNING
	return b
}

// Info makes the incident an information with the status INFO, which the apiserver keeps only as a report.
func (b *IncidentBuilder) Info() *IncidentBuilder {
	b.incident.Status = incidentv1.IncidentStatus_INFO
	return b
}

// DryRun sets the dry-run flag of the incident, which the apiserver then keeps only as a report, also when RESOLVED.
func (b *IncidentBuilder) DryRun() *IncidentBuilder {
	b.incident.DryRun = true
	return b
}

// Resolved makes the incident the end of a failure: the status RESOLVED, with no remediation ladder.
func (b *IncidentBuilder) Resolved() *IncidentBuilder {
	b.incident.Status = incidentv1.IncidentStatus_RESOLVED
	b.incident.RemediationLadder = nil

	return b
}

// WithDevice makes the impact a device of the node, such as a GPU with its UUID, and keeps the remediation ladder.
func (b *IncidentBuilder) WithDevice(kind, id string) *IncidentBuilder {
	b.incident.Impact = []*incidentv1.Impact{{Scope: incidentv1.ScopeType_DEVICE, ComponentKind: kind,
		Identifier: &incidentv1.Impact_Id{Id: id}}}

	return b
}

// WithLadder sets the remediation ladder. [Step] gives a step.
func (b *IncidentBuilder) WithLadder(steps ...*incidentv1.RemediationStep) *IncidentBuilder {
	b.incident.RemediationLadder = steps
	return b
}

// WithTests sets the validation tests that the reporter suggests.
func (b *IncidentBuilder) WithTests(tests ...string) *IncidentBuilder {
	b.incident.ValidationTests = tests
	return b
}

// WithMeasurement adds the message to the measurements of the incident under key, as a google.protobuf.Any.
func (b *IncidentBuilder) WithMeasurement(key string, message proto.Message) *IncidentBuilder {
	ginkgo.GinkgoHelper()

	value, err := anypb.New(message)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	if b.incident.Measurements == nil {
		b.incident.Measurements = map[string]*anypb.Any{}
	}

	b.incident.Measurements[key] = value

	return b
}

// Step returns a step of a remediation ladder.
func Step(scope incidentv1.ScopeType, action string) *incidentv1.RemediationStep {
	return &incidentv1.RemediationStep{Scope: scope, SuggestedAction: action}
}

// Reports returns the IncidentReports of the mode that have the spec of the report of the incident of the reporter.
func (f *Framework) Reports(ctx context.Context, b *IncidentBuilder) ([]v1alpha1.IncidentReport, error) {
	spec, err := convert.IncidentReportSpec(b.node, ReporterAgent, b.incident)
	if err != nil {
		return nil, fmt.Errorf("failed to convert the incident to a report: %w", err)
	}

	want, err := specJSON(&spec)
	if err != nil {
		return nil, fmt.Errorf("failed to read the report of the incident: %w", err)
	}

	list := &v1alpha1.IncidentReportList{}
	if err := f.Client.List(ctx, list); err != nil {
		return nil, fmt.Errorf("failed to list the IncidentReports: %w", err)
	}

	var reports []v1alpha1.IncidentReport

	for i := range list.Items {
		got, err := specJSON(&list.Items[i].Spec)
		if err != nil {
			return nil, fmt.Errorf("failed to read the IncidentReport %s: %w", list.Items[i].Name, err)
		}

		if reflect.DeepEqual(got, want) {
			reports = append(reports, list.Items[i])
		}
	}

	return reports, nil
}

// specJSON returns the JSON value of a report spec, which a comparison reads with no order of the keys.
func specJSON(spec *v1alpha1.IncidentReportSpec) (any, error) {
	data, err := json.Marshal(spec)
	if err != nil {
		return nil, fmt.Errorf("failed to encode the spec: %w", err)
	}

	var value any
	if err := json.Unmarshal(data, &value); err != nil {
		return nil, fmt.Errorf("failed to decode the spec: %w", err)
	}

	return value, nil
}

// Report sends the incidents to the incident gRPC API, one call for each node, and fails the spec on an error.
// NVSentinel: tests/helpers/healthevent.go: SendHealthEvent
func (f *Framework) Report(ctx context.Context, incidents ...*IncidentBuilder) {
	ginkgo.GinkgoHelper()

	gomega.Expect(f.TryReport(ctx, incidents...)).To(gomega.Succeed())
}

// TryReport sends the incidents as ReporterServiceAccount, one call for each node, and returns the first error.
func (f *Framework) TryReport(ctx context.Context, incidents ...*IncidentBuilder) error {
	token, err := f.Incidents.reporterToken(ctx)
	if err != nil {
		return fmt.Errorf("failed to get the token of the reporter: %w", err)
	}

	if err := f.TryReportAs(ctx, token, incidents...); err != nil {
		return fmt.Errorf("failed to report as %s: %w", ReporterAgent, err)
	}

	return nil
}

// TryReportAs sends the incidents with the token, one call for each node, and returns the first error.
func (f *Framework) TryReportAs(ctx context.Context, token string, incidents ...*IncidentBuilder) error {
	for _, node := range callNodes(incidents) {
		if err := f.Incidents.ReportAs(ctx, token, node, callOf(node, incidents)...); err != nil {
			return fmt.Errorf("failed to report the incidents of the node %s: %w", node, err)
		}
	}

	return nil
}

// callNodes returns the nodes of the incidents, in the order of their first incident.
func callNodes(incidents []*IncidentBuilder) []string {
	var nodes []string

	for _, b := range incidents {
		if !slices.Contains(nodes, b.node) {
			nodes = append(nodes, b.node)
		}
	}

	return nodes
}

// callOf returns the incidents of the node, in order: the call of the node.
func callOf(node string, incidents []*IncidentBuilder) []*incidentv1.Incident {
	var call []*incidentv1.Incident

	for _, b := range incidents {
		if b.node == node {
			call = append(call, b.incident)
		}
	}

	return call
}

// ResolveNode reports the end of each impact of the reporter with no validation tests: a RESOLVED for each reason.
// NVSentinel: tests/helpers/healthevent.go: SendHealthyEvent
func (f *Framework) ResolveNode(ctx context.Context, node string) error {
	incident, err := f.GetIncident(ctx, node)
	if apierrors.IsNotFound(err) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("failed to resolve the failures of the node %s: %w", node, err)
	}

	var call []*IncidentBuilder

	for _, entry := range incident.Spec.Incidents {
		for _, impact := range entry.Impact {
			call = addResolved(call, node, impact)
		}
	}

	if len(call) == 0 {
		return nil
	}

	if err := f.TryReport(ctx, call...); err != nil {
		return fmt.Errorf("failed to resolve the failures of the node %s: %w", node, err)
	}

	return nil
}

// addResolved adds an impact of the reporter that validation does not resolve to the RESOLVED incident of its reason.
func addResolved(call []*IncidentBuilder, node string, impact v1alpha1.Impact) []*IncidentBuilder {
	agent, reason, ok := v1alpha1.SplitReason(impact.Reason)
	if !ok || agent != ReporterAgent || impact.AutoResolveOnValidation {
		return call
	}

	i := slices.IndexFunc(call, func(b *IncidentBuilder) bool { return b.incident.GetReason() == reason })
	if i < 0 {
		resolved := NewIncident(node).WithReason(reason).Resolved()
		resolved.incident.Impact = nil
		call = append(call, resolved)
		i = len(call) - 1
	}

	end := resolvedImpact(node, impact)
	if !slices.ContainsFunc(call[i].incident.GetImpact(), func(other *incidentv1.Impact) bool {
		return proto.Equal(other, end)
	}) {
		call[i].incident.Impact = append(call[i].incident.Impact, end)
	}

	return call
}

// resolvedImpact returns the impact of the gRPC API that names the entity of an impact of the Incident of the node.
func resolvedImpact(node string, impact v1alpha1.Impact) *incidentv1.Impact {
	if device, ok := v1alpha1.SelectorOf(impact.Entity); ok {
		return &incidentv1.Impact{Scope: incidentv1.ScopeType_DEVICE, ComponentKind: device.Kind,
			Identifier: &incidentv1.Impact_Id{Id: device.Match}}
	}

	return &incidentv1.Impact{Scope: incidentv1.ScopeType_NODE, ComponentKind: incidentv1.ComponentKindNode,
		Identifier: &incidentv1.Impact_Name{Name: node}}
}

// GetIncident reads the Incident of the node.
func (f *Framework) GetIncident(ctx context.Context, node string) (*v1alpha1.Incident, error) {
	incident := &v1alpha1.Incident{}
	if err := f.Client.Get(ctx, types.NamespacedName{Name: node}, incident); err != nil {
		return nil, fmt.Errorf("failed to read the Incident %s: %w", node, err)
	}

	return incident, nil
}

// Condition returns the condition of the type of the Incident of the node, or nil when there is none.
func (f *Framework) Condition(ctx context.Context, node, conditionType string) *metav1.Condition {
	incident, err := f.GetIncident(ctx, node)
	if err != nil {
		return nil
	}

	return meta.FindStatusCondition(incident.Status.Conditions, conditionType)
}

// WaitForCondition waits until the condition of the Incident of the node has the status, and the reason if not empty.
func (f *Framework) WaitForCondition(ctx context.Context, node, conditionType string,
	conditionStatus metav1.ConditionStatus, reason string,
) *metav1.Condition {
	ginkgo.GinkgoHelper()

	var found *metav1.Condition

	gomega.Eventually(ctx, func() error {
		found = f.Condition(ctx, node, conditionType)
		if found == nil {
			return fmt.Errorf("the Incident %s has no condition %s", node, conditionType)
		}

		if found.Status != conditionStatus || (reason != "" && found.Reason != reason) {
			return fmt.Errorf("the condition %s of the Incident %s is %s (%s: %s), not %s (%s)", conditionType, node,
				found.Status, found.Reason, found.Message, conditionStatus, reason)
		}

		return nil
	}).WithTimeout(Timeout).WithPolling(Interval).Should(gomega.Succeed())

	return found
}
