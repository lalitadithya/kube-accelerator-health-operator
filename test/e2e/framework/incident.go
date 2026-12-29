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
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/convert"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// The defaults of [NewIncident]: a GPU that fell off the bus, and a reboot.
const (
	// DefaultReason is the reason of a GPU that fell off the bus.
	DefaultReason = "DeviceFellOffBus"
	// DefaultAction is the reboot of the node.
	DefaultAction = "REBOOT"
)

// Agent is the agent of the reports of the tests: namespace/name of AgentServiceAccount.
const Agent = Namespace + "/" + AgentServiceAccount

// IncidentBuilder builds an incident of the IncidentServiceV1 API, and keeps the node of its call.
// NVSentinel: tests/helpers/healthevent.go: HealthEventTemplate
type IncidentBuilder struct {
	// nodeName is the name of the node of the call of the incident.
	nodeName string
	// incident is the incident that the builder builds.
	incident *incidentv1.Incident
}

// NewIncident returns a builder of a critical failure of the node, with the defaults and one step: [DefaultAction].
// NVSentinel: tests/helpers/healthevent.go: NewHealthEvent
func NewIncident(nodeName string) *IncidentBuilder {
	return &IncidentBuilder{
		nodeName: nodeName,
		incident: &incidentv1.Incident{
			Impact: []*incidentv1.Impact{{
				Scope:         incidentv1.ScopeType_NODE,
				ComponentKind: incidentv1.ComponentKindNode,
				Identifier:    &incidentv1.Impact_Name{Name: nodeName},
			}},
			Reason: DefaultReason,
			Status: incidentv1.IncidentStatus_CRITICAL,
			RemediationLadder: []*incidentv1.RemediationStep{
				{Scope: incidentv1.ScopeType_NODE, SuggestedAction: DefaultAction},
			},
		},
	}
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

// Resolved makes the incident the end of a failure: the status RESOLVED, with no recovery ladder.
func (b *IncidentBuilder) Resolved() *IncidentBuilder {
	b.incident.Status = incidentv1.IncidentStatus_RESOLVED
	b.incident.RemediationLadder = nil

	return b
}

// WithDevice makes the impact a device of the node, such as a GPU with its UUID, and keeps the recovery ladder.
func (b *IncidentBuilder) WithDevice(kind, id string) *IncidentBuilder {
	b.incident.Impact = []*incidentv1.Impact{{
		Scope:         incidentv1.ScopeType_DEVICE,
		ComponentKind: kind,
		Identifier:    &incidentv1.Impact_Id{Id: id},
	}}

	return b
}

// WithLadder sets the recovery ladder. [Step] gives a step.
func (b *IncidentBuilder) WithLadder(ladder ...*incidentv1.RemediationStep) *IncidentBuilder {
	b.incident.RemediationLadder = ladder
	return b
}

// WithTests sets the validation tests that the agent suggests.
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

// Step returns a step of a recovery ladder.
func Step(scope incidentv1.ScopeType, action string) *incidentv1.RemediationStep {
	return &incidentv1.RemediationStep{Scope: scope, SuggestedAction: action}
}

// reportPageSize is the size of a page of a list of the IncidentReports: the apiserver refuses a list with no limit.
const reportPageSize = 500

// ListReports returns all the IncidentReports of the mode, from the pages of a list.
func ListReports(ctx context.Context, reader client.Reader) ([]incidentv1alpha1.IncidentReport, error) {
	var (
		reports       []incidentv1alpha1.IncidentReport
		continueToken string
	)

	for {
		page := &incidentv1alpha1.IncidentReportList{}

		err := reader.List(ctx, page, client.Limit(reportPageSize), client.Continue(continueToken))
		if err != nil {
			return nil, fmt.Errorf("failed to list the IncidentReports: %w", err)
		}

		reports = append(reports, page.Items...)

		if page.Continue == "" {
			return reports, nil
		}

		continueToken = page.Continue
	}
}

// Reports returns the IncidentReports of the mode that have the spec of the report of the incident of the agent.
func (f *Framework) Reports(ctx context.Context, builder *IncidentBuilder) ([]incidentv1alpha1.IncidentReport, error) {
	spec, err := convert.IncidentReportSpec(builder.nodeName, Agent, builder.incident)
	if err != nil {
		return nil, fmt.Errorf("failed to convert the incident to a report: %w", err)
	}

	want, err := specJSON(&spec)
	if err != nil {
		return nil, fmt.Errorf("failed to read the report of the incident: %w", err)
	}

	all, err := ListReports(ctx, f.ReportsClient)
	if err != nil {
		return nil, err
	}

	var reports []incidentv1alpha1.IncidentReport

	for _, report := range all {
		got, err := specJSON(&report.Spec)
		if err != nil {
			return nil, fmt.Errorf("failed to read the IncidentReport %s: %w", report.Name, err)
		}

		if reflect.DeepEqual(got, want) {
			reports = append(reports, report)
		}
	}

	return reports, nil
}

// specJSON returns the JSON value of a report spec, which a comparison reads with no order of the keys.
func specJSON(spec *incidentv1alpha1.IncidentReportSpec) (any, error) {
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

// TryReport sends the incidents as AgentServiceAccount, one call for each node, and returns the first error.
func (f *Framework) TryReport(ctx context.Context, incidents ...*IncidentBuilder) error {
	token, err := f.Incidents.agentToken(ctx)
	if err != nil {
		return fmt.Errorf("failed to get the token of the agent: %w", err)
	}

	if err := f.TryReportAs(ctx, token, incidents...); err != nil {
		return fmt.Errorf("failed to report as %s: %w", Agent, err)
	}

	return nil
}

// TryReportAs sends the incidents with the token, one call for each node, and returns the first error.
func (f *Framework) TryReportAs(ctx context.Context, token string, incidents ...*IncidentBuilder) error {
	for _, nodeName := range callNodes(incidents) {
		if err := f.Incidents.ReportAs(ctx, token, nodeName, callOf(nodeName, incidents)...); err != nil {
			return fmt.Errorf("failed to report the incidents of the node %s: %w", nodeName, err)
		}
	}

	return nil
}

// callNodes returns the names of the nodes of the incidents, in the order of their first incident.
func callNodes(incidents []*IncidentBuilder) []string {
	var nodeNames []string

	for _, b := range incidents {
		if !slices.Contains(nodeNames, b.nodeName) {
			nodeNames = append(nodeNames, b.nodeName)
		}
	}

	return nodeNames
}

// callOf returns the incidents of the node, in order: the call of the node.
func callOf(nodeName string, incidents []*IncidentBuilder) []*incidentv1.Incident {
	var call []*incidentv1.Incident

	for _, b := range incidents {
		if b.nodeName == nodeName {
			call = append(call, b.incident)
		}
	}

	return call
}

// ResolveNode reports the end of each impact of the agent with no validation tests: a RESOLVED for each reason.
// NVSentinel: tests/helpers/healthevent.go: SendHealthyEvent
func (f *Framework) ResolveNode(ctx context.Context, nodeName string) error {
	incident, err := f.GetIncident(ctx, nodeName)
	if apierrors.IsNotFound(err) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("failed to resolve the impacts of the node %s: %w", nodeName, err)
	}

	var call []*IncidentBuilder

	for _, entry := range incident.Spec.Incidents {
		for _, impact := range entry.Impact {
			call = addResolved(call, nodeName, impact)
		}
	}

	if len(call) == 0 {
		return nil
	}

	if err := f.TryReport(ctx, call...); err != nil {
		return fmt.Errorf("failed to resolve the impacts of the node %s: %w", nodeName, err)
	}

	return nil
}

// addResolved adds an impact of the agent that validation does not resolve to the RESOLVED incident of its reason.
func addResolved(call []*IncidentBuilder, nodeName string, impact incidentv1alpha1.Impact) []*IncidentBuilder {
	if impact.Agent != Agent || len(impact.ValidationTests) > 0 {
		return call
	}

	var resolved *IncidentBuilder

	for _, candidate := range call {
		if candidate.incident.GetReason() == impact.Reason {
			resolved = candidate
			break
		}
	}

	if resolved == nil {
		resolved = NewIncident(nodeName).
			WithReason(impact.Reason).
			Resolved()
		resolved.incident.Impact = nil
		call = append(call, resolved)
	}

	end := resolvedImpact(nodeName, impact)

	for _, other := range resolved.incident.GetImpact() {
		if proto.Equal(other, end) {
			return call
		}
	}

	resolved.incident.Impact = append(resolved.incident.Impact, end)

	return call
}

// resolvedImpact returns the impact of the gRPC API that names the entity of an impact of the Incident of the node.
func resolvedImpact(nodeName string, impact incidentv1alpha1.Impact) *incidentv1.Impact {
	if device, ok := incidentv1alpha1.SelectorOf(impact.Entity); ok {
		return &incidentv1.Impact{
			Scope:         incidentv1.ScopeType_DEVICE,
			ComponentKind: device.Kind,
			Identifier:    &incidentv1.Impact_Id{Id: device.Match},
		}
	}

	return &incidentv1.Impact{
		Scope:         incidentv1.ScopeType_NODE,
		ComponentKind: incidentv1.ComponentKindNode,
		Identifier:    &incidentv1.Impact_Name{Name: nodeName},
	}
}

// GetIncident reads the Incident of the node.
func (f *Framework) GetIncident(ctx context.Context, nodeName string) (*incidentv1alpha1.Incident, error) {
	incident := &incidentv1alpha1.Incident{}
	if err := f.Client.Get(ctx, types.NamespacedName{Name: nodeName}, incident); err != nil {
		return nil, fmt.Errorf("failed to read the Incident %s: %w", nodeName, err)
	}

	return incident, nil
}

// Condition returns the condition of the type of the Incident of the node, or nil when there is none.
func (f *Framework) Condition(ctx context.Context, nodeName, conditionType string) *metav1.Condition {
	incident, err := f.GetIncident(ctx, nodeName)
	if err != nil {
		return nil
	}

	return meta.FindStatusCondition(incident.Status.Conditions, conditionType)
}

// WaitForCondition waits until the condition of the Incident of the node has the status, and the reason if not empty.
func (f *Framework) WaitForCondition(
	ctx context.Context,
	nodeName string,
	conditionType string,
	conditionStatus metav1.ConditionStatus,
	reason string,
) *metav1.Condition {
	ginkgo.GinkgoHelper()

	var found *metav1.Condition

	gomega.Eventually(ctx, func() error {
		found = f.Condition(ctx, nodeName, conditionType)
		if found == nil {
			return fmt.Errorf("the Incident %s has no condition %s", nodeName, conditionType)
		}

		hasStatus := found.Status == conditionStatus
		hasReason := reason == "" || found.Reason == reason

		if !hasStatus || !hasReason {
			return fmt.Errorf(
				"the condition %s of the Incident %s is %s (%s: %s), not %s (%s)",
				conditionType,
				nodeName,
				found.Status,
				found.Reason,
				found.Message,
				conditionStatus,
				reason,
			)
		}

		return nil
	}).
		WithTimeout(Timeout).
		WithPolling(Interval).
		Should(gomega.Succeed())

	return found
}
