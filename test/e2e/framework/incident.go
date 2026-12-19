package framework

import (
	"context"
	"fmt"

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

// The defaults of [NewIncident]: a GPU fell off the bus, and the recovery is a reboot of the node. This is the default
// event of the tests of NVSentinel: XID 79, with the recommended action RESTART_VM.
const (
	DefaultAgent  = "e2e"
	DefaultReason = "DeviceFellOffBus"
	DefaultAction = "REBOOT"
)

// IncidentBuilder builds an incident of the IncidentServiceV1 API.
// NVSentinel: tests/helpers/healthevent.go: HealthEventTemplate
type IncidentBuilder struct {
	incident *incidentv1.Incident
}

// NewIncident returns a builder of a critical failure of the node, with [DefaultAgent], [DefaultReason], and a
// recovery ladder with one step: [DefaultAction] on the node.
// NVSentinel: tests/helpers/healthevent.go: NewHealthEvent
func NewIncident(node string) *IncidentBuilder {
	return &IncidentBuilder{incident: &incidentv1.Incident{
		Impact: &incidentv1.Impact{
			Scope:         incidentv1.ScopeType_NODE,
			ComponentKind: "node",
			Identifier:    &incidentv1.Impact_Name{Name: node},
			Node:          node,
		},
		Agent:  DefaultAgent,
		Reason: DefaultReason,
		Status: incidentv1.IncidentStatus_CRITICAL,
		RecoveryLadder: []*incidentv1.RecoveryStep{
			{Scope: incidentv1.ScopeType_NODE, SuggestedAction: DefaultAction},
		},
	}}
}

// WithAgent sets the agent that reports the incident.
// NVSentinel: tests/helpers/healthevent.go: HealthEventTemplate.WithAgent
func (b *IncidentBuilder) WithAgent(agent string) *IncidentBuilder {
	b.incident.Agent = agent
	return b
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

// Info makes the incident an information, which has the status INFO. The apiserver does not process it: with the
// history on, it keeps only its report.
func (b *IncidentBuilder) Info() *IncidentBuilder {
	b.incident.Status = incidentv1.IncidentStatus_INFO
	return b
}

// DryRun sets the dry-run flag of the incident. The apiserver does not process it, also when it is RESOLVED: with the
// history on, it keeps only its report.
func (b *IncidentBuilder) DryRun() *IncidentBuilder {
	b.incident.DryRun = true
	return b
}

// Resolved makes the incident the end of a failure: the status RESOLVED, with no recovery ladder.
func (b *IncidentBuilder) Resolved() *IncidentBuilder {
	b.incident.Status = incidentv1.IncidentStatus_RESOLVED
	b.incident.RecoveryLadder = nil

	return b
}

// WithDevice makes the impact a device of the node, for example the GPU with the given UUID. The recovery ladder does
// not change: use [IncidentBuilder.WithLadder] for a device step.
func (b *IncidentBuilder) WithDevice(kind, id string) *IncidentBuilder {
	b.incident.Impact.Scope = incidentv1.ScopeType_DEVICE
	b.incident.Impact.ComponentKind = kind
	b.incident.Impact.Identifier = &incidentv1.Impact_Id{Id: id}

	return b
}

// WithLadder sets the recovery ladder. [Step] gives a step.
func (b *IncidentBuilder) WithLadder(steps ...*incidentv1.RecoveryStep) *IncidentBuilder {
	b.incident.RecoveryLadder = steps
	return b
}

// WithTests sets the validation tests that the reporter suggests.
func (b *IncidentBuilder) WithTests(tests ...string) *IncidentBuilder {
	b.incident.ValidationTests = tests
	return b
}

// WithMeasurement adds a measurement to the incident: the message, as a google.protobuf.Any. The history of the
// incident service keeps the measurements, and the name of an IncidentReport includes them.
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
func Step(scope incidentv1.ScopeType, action string) *incidentv1.RecoveryStep {
	return &incidentv1.RecoveryStep{Scope: scope, SuggestedAction: action}
}

// ReportName returns the name that the incident service gives to the IncidentReport of the incident: the first
// characters of the hash of the spec of the report.
func ReportName(b *IncidentBuilder) (string, error) {
	report, err := convert.IncidentReport(b.incident)
	if err != nil {
		return "", err
	}

	return report.Name, nil
}

// Report sends the incidents to the incident gRPC API of the apiserver in one batch, and fails the spec when the API
// returns an error.
// NVSentinel: tests/helpers/healthevent.go: SendHealthEvent
func (f *Framework) Report(ctx context.Context, incidents ...*IncidentBuilder) {
	ginkgo.GinkgoHelper()

	gomega.Expect(f.TryReport(ctx, incidents...)).To(gomega.Succeed())
}

// TryReport sends the incidents to the incident gRPC API of the apiserver in one batch, and returns the error of the
// API. For example, the API refuses a failure of a Node that does not exist with Unavailable.
func (f *Framework) TryReport(ctx context.Context, incidents ...*IncidentBuilder) error {
	batch := make([]*incidentv1.Incident, 0, len(incidents))
	for _, b := range incidents {
		batch = append(batch, b.incident)
	}

	return f.Incidents.Report(ctx, batch...)
}

// TryReportAs sends the incidents in one batch with the token, or with no token for an empty token, and returns the
// error of the API.
func (f *Framework) TryReportAs(ctx context.Context, token string, incidents ...*IncidentBuilder) error {
	batch := make([]*incidentv1.Incident, 0, len(incidents))
	for _, b := range incidents {
		batch = append(batch, b.incident)
	}

	return f.Incidents.ReportAs(ctx, token, batch...)
}

// ResolveNode reports the end of each open failure in the Incident of the node: one RESOLVED incident for each
// impact, with no reason, so that the incident service removes the full impact. It does nothing when the node has no
// Incident.
// NVSentinel: tests/helpers/healthevent.go: SendHealthyEvent
func (f *Framework) ResolveNode(ctx context.Context, node string) error {
	incident, err := f.GetIncident(ctx, node)
	if apierrors.IsNotFound(err) {
		return nil
	}

	if err != nil {
		return err
	}

	var batch []*incidentv1.Incident

	for _, entry := range incident.Spec.Incidents {
		for _, impact := range entry.Impact {
			b := NewIncident(node).WithReason("").Resolved()
			if impact.Selector.Kind != v1alpha1.EntityKindNode {
				b.WithDevice(impact.Selector.Kind, impact.Selector.Match)
			}

			batch = append(batch, b.incident)
		}
	}

	if len(batch) == 0 {
		return nil
	}

	return f.Incidents.Report(ctx, batch...)
}

// GetIncident reads the Incident of the node.
func (f *Framework) GetIncident(ctx context.Context, node string) (*v1alpha1.Incident, error) {
	incident := &v1alpha1.Incident{}
	if err := f.Client.Get(ctx, types.NamespacedName{Name: node}, incident); err != nil {
		return nil, err
	}

	return incident, nil
}

// Condition returns the condition of the given type of the Incident of the node. It returns nil when the node has no
// Incident, or when the Incident has no such condition.
func (f *Framework) Condition(ctx context.Context, node, conditionType string) *metav1.Condition {
	incident, err := f.GetIncident(ctx, node)
	if err != nil {
		return nil
	}

	return meta.FindStatusCondition(incident.Status.Conditions, conditionType)
}

// WaitForCondition waits until the Incident of the node has the condition of the given type, with the status and the
// reason. An empty reason matches each reason. It returns the condition.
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
