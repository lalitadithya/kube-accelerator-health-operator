package incidentservice

// This file is the safeguards of the incident path: the incidents that the service drops before it writes them. The
// write of a node decides after it reads the Incident of the node, so a rule reads the failures that the incidents
// give together. A dropped incident writes nothing, and takes no token of the secondary limits: the settle gives the
// token back. The reply is still a success, and the report path still creates its IncidentReport.
//
// A rule that fails to evaluate for an open incident is an error, not a match: the write of the node fails (see
// ErrRuleEvaluation).

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/breaker"
)

// The reasons of a drop, in the logs and in the metric of the drops.
const (
	// dropInfo is an incident with the status INFO: an information, which the service does not process.
	dropInfo = "info"
	// dropDryRun is an incident with the dry-run flag, which the service does not process.
	dropDryRun = "dry-run"
	// dropNoRule is an incident that no rule of the PipelinePolicies can select.
	dropNoRule = "no-rule"
	// dropBreakerTripped is an incident whose policies all have a TRIPPED circuit breaker.
	dropBreakerTripped = "breaker-tripped"
)

// failureTypes are the types of the failures that the service writes: the types that typeOf gives.
var failureTypes = []v1alpha1.IncidentType{v1alpha1.IncidentTypeNodeFailed, v1alpha1.IncidentTypeNodeDegraded,
	v1alpha1.IncidentTypeDeviceFailed, v1alpha1.IncidentTypeDeviceDegraded}

// BreakerStates tells whether a circuit breaker is TRIPPED, from the state that the quarantine stage keeps in the
// ConfigMap of the breaker. The state comes from a cache, so a request makes no read of the kube-apiserver. A
// ConfigMap that the cache does not have is not TRIPPED.
type BreakerStates interface {
	Tripped(configMap string) bool
}

// ErrRuleEvaluation means that a rule of the PipelinePolicies failed to evaluate for an open incident of the node. The
// error names the rule as policy/rule, and the error of the evaluation. The service writes nothing for the node, and
// the reply is FailedPrecondition: the state of a policy causes the error, and each retry fails in the same way until
// the policy or the incident changes. The writes of the nodes before the node stand.
var ErrRuleEvaluation = errors.New("a rule of the PipelinePolicies failed to evaluate")

// Safeguards decide which incidents of a node the incident path drops (see keep). First, the service never processes
// an incident with the status INFO or with the dry-run flag. Then it drops an open incident that no rule of any stage
// of the PipelinePolicies can select. It also drops an incident whose policies all have a TRIPPED circuit breaker: the
// policies of the rules that can select it. It never drops another RESOLVED incident: a dropped end would keep a node
// in quarantine. The service reads the PipelinePolicies once, when it starts, as the controllers do.
type Safeguards struct {
	policies *pipelinepolicy.Policies
	states   BreakerStates
	// breakers are the ConfigMaps of the circuit breakers of each policy.
	breakers map[string][]string
	// aggregate are the policies of each failure type with a rule that can need more than one incident of a failure
	// (see pipelinepolicy.AggregatePolicies).
	aggregate map[v1alpha1.IncidentType][]string
	// aggregateErrors are the errors of the rules that failed to evaluate for a failure type, at the start. Each open
	// incident of the type then fails.
	aggregateErrors map[v1alpha1.IncidentType]error
}

// NewSafeguards returns the safeguards of the policies, with the states of their circuit breakers. It logs each
// failure type with a rule that can need more than one incident of a failure of the type. It also logs each failure
// type with a rule that fails to evaluate for it.
func NewSafeguards(policies *pipelinepolicy.Policies, states BreakerStates) *Safeguards {
	g := &Safeguards{policies: policies, states: states, breakers: map[string][]string{},
		aggregate: map[v1alpha1.IncidentType][]string{}, aggregateErrors: map[v1alpha1.IncidentType]error{}}

	for _, policy := range policies.Items() {
		for _, cb := range policy.Spec.CircuitBreakers {
			g.breakers[policy.Name] = append(g.breakers[policy.Name], breaker.ConfigMapName(policy.Name, cb.Name))
		}
	}

	for _, incidentType := range failureTypes {
		names, err := pipelinepolicy.AggregatePolicies(policies, incidentType)
		if err != nil {
			g.aggregateErrors[incidentType] = err
			klog.ErrorS(err, "A rule of the PipelinePolicies failed to evaluate for a failure type: each open "+
				"incident of the type fails", "type", incidentType)
		}

		if len(names) > 0 {
			g.aggregate[incidentType] = names
			klog.InfoS("The safeguards keep each open incident of the failure type: a rule can need more than one "+
				"incident of the failure", "type", incidentType, "policies", names)
		}
	}

	return g
}

// droppedIncident is an incident that the safeguards dropped, with the reason of the drop.
type droppedIncident struct {
	incident *incidentv1.Incident
	reason   string
}

// keep returns the incidents of the node that the safeguards keep, in their order, and the dropped incidents. spec
// is the Incident of the node before the batch, or an empty spec. keep does not change it. The drops of the INFO and
// the dry-run incidents need no policy, so a nil Safeguards drops them too, and keeps each other incident.
//
// A rule can select an open incident in three ways. It matches the failure of the incident alone. It matches a
// failure that the incident changes in the merged batch (see mergedPolicies). Or it can need more than one incident
// of a failure of the type of the incident (see pipelinepolicy.AggregatePolicies). A rule that fails to evaluate for
// an open incident gives an error that wraps ErrRuleEvaluation, and keep keeps no incident.
func (g *Safeguards) keep(node string, spec *v1alpha1.IncidentSpec,
	incidents []*incidentv1.Incident) ([]*incidentv1.Incident, []droppedIncident, error) {
	var (
		kept    []*incidentv1.Incident
		dropped []droppedIncident
		merged  *mergedBatch
	)

	for i, incident := range incidents {
		reason := notProcessed(incident)
		if reason == "" && g != nil {
			var err error

			reason, err = g.drop(node, incident, func() ([]string, error) {
				if merged == nil {
					merged = mergeBatch(spec, node, incidents)
				}

				return g.mergedPolicies(merged, i)
			})
			if err != nil {
				return nil, dropped, fmt.Errorf("%w for the incident %s of node %s: %w", ErrRuleEvaluation,
					incident.GetReason(), node, err)
			}
		}

		if reason == "" {
			kept = append(kept, incident)

			continue
		}

		dropped = append(dropped, droppedIncident{incident: incident, reason: reason})
	}

	return kept, dropped, nil
}

// notProcessed returns the reason to drop an incident that the service never processes, or "". These are an
// incident with the status INFO (info), and an incident with the dry-run flag (dry-run), also a RESOLVED incident. An
// INFO incident with the flag is info.
func notProcessed(incident *incidentv1.Incident) string {
	switch {
	case incident.GetStatus() == incidentv1.IncidentStatus_INFO:
		return dropInfo
	case incident.GetDryRun():
		return dropDryRun
	default:
		return ""
	}
}

// drop returns the reason to drop the incident, or "" to keep it. It evaluates the failure of the incident alone
// first. Only when that gives no policy with a closed breaker, it adds the policies of more, the merged batch. It
// returns the error of a rule that fails to evaluate.
func (g *Safeguards) drop(node string, incident *incidentv1.Incident, more func() ([]string, error)) (string, error) {
	if incident.GetStatus() == incidentv1.IncidentStatus_RESOLVED {
		return "", nil
	}

	policies, err := g.selecting(failureOf(node, incident))
	if err != nil {
		return "", err
	}

	if !g.selectable(policies) {
		merged, err := more()
		if err != nil {
			return "", err
		}

		policies = append(policies, merged...)
	}

	switch {
	case len(policies) == 0:
		return dropNoRule, nil
	case g.selectable(policies):
		return "", nil
	default:
		return dropBreakerTripped, nil
	}
}

// mergedPolicies returns the policies of the rules that can select a failure that the incident i of the batch
// changes. These are the failure of its type after the full batch, and each failure that its reason leaves, before
// the incident and after the batch. The batch applies to the Incident as the write read it.
//
// A rule that reads one incident selects a failure only after the incident that it matches comes. An incident that
// comes before that, and that no rule selects, is dropped: the failure does not get its impact later.
func (g *Safeguards) mergedPolicies(merged *mergedBatch, i int) ([]string, error) {
	after, err := merged.policiesAfter(g, typeOf(merged.incidents[i]))
	if err != nil {
		return nil, err
	}

	policies := slices.Clone(after)

	for j := range merged.moved[i] {
		moved := &merged.moved[i][j]
		if moved.Status == metav1.ConditionTrue {
			selecting, err := g.selecting(moved)
			if err != nil {
				return nil, err
			}

			policies = append(policies, selecting...)
		}

		after, err := merged.policiesAfter(g, moved.Type)
		if err != nil {
			return nil, err
		}

		policies = append(policies, after...)
	}

	return policies, nil
}

// selecting returns the policies with a rule that can select the failure: a rule that matches it, or a rule that can
// need more than one incident of a failure of its type. It returns the error of a rule that fails to evaluate for the
// failure, or for its type at the start.
func (g *Safeguards) selecting(failure *v1alpha1.IncidentEntry) ([]string, error) {
	if err := g.aggregateErrors[failure.Type]; err != nil {
		return nil, err
	}

	policies, err := pipelinepolicy.MatchingPolicies(g.policies, failure)
	if err != nil {
		return nil, err
	}

	return append(policies, g.aggregate[failure.Type]...), nil
}

// selectable reports whether one of the policies has no TRIPPED circuit breaker.
func (g *Safeguards) selectable(policies []string) bool {
	return slices.ContainsFunc(policies, func(policy string) bool { return !g.tripped(policy) })
}

// tripped reports whether a circuit breaker of the policy is TRIPPED. A tripped breaker stops the quarantines of the
// quarantine stage. A policy with no breaker is never tripped.
func (g *Safeguards) tripped(policy string) bool {
	for _, configMap := range g.breakers[policy] {
		if g.states.Tripped(configMap) {
			return true
		}
	}

	return false
}

// failureOf returns the failure that the incident of the node gives alone: the entry that it opens in an empty
// Incident, as the stages read it.
func failureOf(node string, incident *incidentv1.Incident) *v1alpha1.IncidentEntry {
	spec := &v1alpha1.IncidentSpec{}
	apply(spec, node, []*incidentv1.Incident{incident})

	for i := range spec.Incidents {
		if spec.Incidents[i].Status == metav1.ConditionTrue {
			return &spec.Incidents[i]
		}
	}

	return &v1alpha1.IncidentEntry{}
}

// mergedBatch is the batch of a node, merged into the Incident of the node in the order of the batch.
type mergedBatch struct {
	incidents []*incidentv1.Incident
	// spec is the Incident after the full batch.
	spec *v1alpha1.IncidentSpec
	// moved holds copies of the failures that the reason of each incident moves from, just before the incident. These
	// are the failures of other types whose impact on its entity has its reason, as after a change of the severity.
	moved [][]v1alpha1.IncidentEntry
	// policies holds the policies of policiesAfter for each failure type, after the first evaluation.
	policies map[v1alpha1.IncidentType][]string
}

// mergeBatch applies the incidents of the node to a copy of spec, in order. It skips the incidents that the service
// never processes.
func mergeBatch(spec *v1alpha1.IncidentSpec, node string, incidents []*incidentv1.Incident) *mergedBatch {
	merged := &mergedBatch{incidents: incidents, spec: spec.DeepCopy(),
		moved: make([][]v1alpha1.IncidentEntry, len(incidents)), policies: map[v1alpha1.IncidentType][]string{}}

	for i, incident := range incidents {
		if notProcessed(incident) != "" {
			continue
		}

		if incident.GetStatus() != incidentv1.IncidentStatus_RESOLVED {
			merged.moved[i] = movedFrom(merged.spec, node, incident)
		}

		apply(merged.spec, node, incidents[i:i+1])
	}

	return merged
}

// policiesAfter returns the policies of the rules that can select the failure of the type after the full batch: the
// rules that match it, and the rules that can need more than one incident of the type. A failure that is not open
// gives no policy. The caller must not change the result. It returns the error of a rule that fails to evaluate.
func (m *mergedBatch) policiesAfter(g *Safeguards, incidentType v1alpha1.IncidentType) ([]string, error) {
	policies, done := m.policies[incidentType]
	if done {
		return policies, nil
	}

	for i := range m.spec.Incidents {
		failure := &m.spec.Incidents[i]
		if failure.Type == incidentType && failure.Status == metav1.ConditionTrue {
			var err error
			if policies, err = g.selecting(failure); err != nil {
				return nil, err
			}
		}
	}

	m.policies[incidentType] = policies

	return policies, nil
}

// movedFrom returns copies of the open failures of spec of another type than the incident, whose impact on its entity
// has its reason. open moves the reason from them to the failure of the incident. A resolved failure keeps the impact
// of its last failure, so it does not count.
func movedFrom(spec *v1alpha1.IncidentSpec, node string, incident *incidentv1.Incident) []v1alpha1.IncidentEntry {
	reason := incident.GetReason()
	if reason == "" {
		return nil
	}

	selector := selectorOf(incident.GetImpact(), node)
	incidentType := typeOf(incident)

	var failures []v1alpha1.IncidentEntry

	for _, entry := range spec.Incidents {
		hasReason := slices.ContainsFunc(entry.Impact, func(impact v1alpha1.Impact) bool {
			return impact.Selector == selector && slices.Contains(impact.Reasons, reason)
		})
		if entry.Type != incidentType && entry.Status != metav1.ConditionFalse && hasReason {
			failures = append(failures, *entry.DeepCopy())
		}
	}

	return failures
}

// recordDrops counts the dropped incidents of the node in the metric of the drops, and logs them. Each drop is also an
// event of the span of the Report: the trace tells why a report changed nothing.
func recordDrops(ctx context.Context, node string, dropped []droppedIncident) {
	logger := klog.FromContext(ctx)
	span := trace.SpanFromContext(ctx)

	for _, d := range dropped {
		droppedIncidents.WithLabelValues(d.reason).Inc()
		logger.V(2).Info("Dropped an incident", "node", node, "incident", d.incident.GetReason(), "dropReason",
			d.reason)
		span.AddEvent("incident.dropped", trace.WithAttributes(attribute.String("k8s.node.name", node),
			attribute.String("incident.reason", d.incident.GetReason()), attribute.String("drop.reason", d.reason)))
	}
}
