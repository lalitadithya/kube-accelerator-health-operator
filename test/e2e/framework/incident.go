package framework

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/convert"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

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

// Step returns a step of a recovery ladder.
func Step(scope incidentv1.ScopeType, action string) *incidentv1.RemediationStep {
	return &incidentv1.RemediationStep{Scope: scope, SuggestedAction: action}
}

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
