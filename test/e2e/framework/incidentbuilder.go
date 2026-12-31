package framework

import (
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// IncidentBuilder builds an incident of the IncidentServiceV1 API, and keeps the node of its call.
// NVSentinel: tests/helpers/healthevent.go: HealthEventTemplate
type IncidentBuilder struct {
	// nodeName is the name of the node of the call of the incident.
	nodeName string
	// incident is the incident that the builder builds.
	incident *incidentv1.Incident
}

// WithReason sets the reason of the incident.
func (b *IncidentBuilder) WithReason(reason string) *IncidentBuilder {
	b.incident.Reason = reason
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

// Resolved makes the incident the resolve of an impact: the status RESOLVED, with no recovery ladder.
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
