package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// escalationManager is the field manager of the copies of the controller.
const escalationManager = "escalation"

// nextTypes are the entries of the copies of the failures of each type: the next scope, with the same severity.
var nextTypes = map[v1alpha1.IncidentType]v1alpha1.IncidentType{
	v1alpha1.IncidentTypeDeviceFailed:   v1alpha1.IncidentTypeNodeFailed,
	v1alpha1.IncidentTypeDeviceDegraded: v1alpha1.IncidentTypeNodeDegraded,
}

// errNoAgent means that the controller has no agent for its copies: its identity is not a service account.
var errNoAgent = errors.New("the incident controller has no agent: it does not run as a service account")

// wantedCopies returns the apply of the copies of the Escalation requests of the stages, as entries of the copies.
func (r *Reconciler) wantedCopies(incident *v1alpha1.Incident) ([]v1alpha1.IncidentEntry, error) {
	var entries []v1alpha1.IncidentEntry

	for _, request := range stageRequests(&incident.Status) {
		if request.Type != v1alpha1.StageRequestEscalation {
			continue
		}

		next, ok := nextTypes[request.IncidentType]

		switch {
		case r.agent == "":
			return nil, fmt.Errorf("failed to copy the impact %s of %s: %w", request.Reason, request.Agent, errNoAgent)
		case !ok:
			return nil, fmt.Errorf("failed to copy the impact %s of %s: the failure %s has no next scope that the "+
				"controller supports", request.Reason, request.Agent, request.IncidentType)
		case !slices.ContainsFunc(incident.Spec.Incidents, func(e v1alpha1.IncidentEntry) bool { return e.Type == next }):
			return nil, fmt.Errorf("failed to copy the impact %s of %s: the Incident has no entry %s", request.Reason,
				request.Agent, next)
		}

		source := findImpact(&incident.Spec, request.IncidentType, request.Entity, request.Reason, request.Agent)
		if source == nil {
			return nil, fmt.Errorf("failed to copy the impact %s of %s: the entry %s has no impact of the entity %q",
				request.Reason, request.Agent, request.IncidentType, request.Entity)
		}

		entries = r.withCopy(entries, next, source)
	}

	return entries, nil
}

// withCopy returns entries with the copy of source in the entry next: open while a source of the copy is open.
func (r *Reconciler) withCopy(entries []v1alpha1.IncidentEntry, next v1alpha1.IncidentType,
	source *v1alpha1.Impact) []v1alpha1.IncidentEntry {
	i := slices.IndexFunc(entries, func(e v1alpha1.IncidentEntry) bool { return e.Type == next })
	if i < 0 {
		entries = append(entries, v1alpha1.IncidentEntry{Type: next})
		i = len(entries) - 1
	}

	j := slices.IndexFunc(entries[i].Impact, func(c v1alpha1.Impact) bool {
		return c.Entity == source.Entity && c.Reason == source.Reason
	})
	if j >= 0 {
		entries[i].Impact[j].Resolved = entries[i].Impact[j].Resolved && source.Resolved

		return entries
	}

	entries[i].Impact = append(entries[i].Impact, v1alpha1.Impact{Entity: source.Entity, Reason: source.Reason,
		Agent: r.agent, Resolved: source.Resolved, ValidationTests: slices.Clone(source.ValidationTests),
		RecoveryLadder: slices.DeleteFunc(slices.Clone(source.RecoveryLadder), func(step v1alpha1.RecoveryStep) bool {
			return step.Scope == v1alpha1.ScopeDevice
		})})

	return entries
}

// copiesChanged reports whether spec does not have a copy of copies, or has it with another resolved.
func copiesChanged(spec *v1alpha1.IncidentSpec, copies []v1alpha1.IncidentEntry) bool {
	for _, entry := range copies {
		for _, copied := range entry.Impact {
			stored := findImpact(spec, entry.Type, copied.Entity, copied.Reason, copied.Agent)
			if stored == nil || stored.Resolved != copied.Resolved {
				return true
			}
		}
	}

	return false
}

// escalate is case 4: it applies the copies as field manager escalation, on the read version, and returns the reply.
func (r *Reconciler) escalate(ctx context.Context, incident *v1alpha1.Incident,
	copies []v1alpha1.IncidentEntry) (*unstructured.Unstructured, error) {
	tracing.SetAnnotation(ctx, incident)

	spec := &v1alpha1.IncidentSpec{Incidents: copies}

	reply, err := kubeclient.ApplySpec(ctx, r.client, incident, spec, escalationManager, true)
	if err != nil {
		return nil, fmt.Errorf("failed to apply the copies of node %s: %w", v1alpha1.NodeName(&incident.Spec), err)
	}

	klog.FromContext(ctx).V(2).Info("Applied the copies of the escalations", "node",
		v1alpha1.NodeName(&incident.Spec))

	return reply, nil
}

// stageRequests returns the requests of the sections of the stages, in the order of the pipeline.
func stageRequests(status *v1alpha1.IncidentStatus) []v1alpha1.StageRequest {
	var requests []v1alpha1.StageRequest

	if status.Quarantine != nil {
		requests = append(requests, status.Quarantine.Requests...)
	}

	if status.Drain != nil {
		requests = append(requests, status.Drain.Requests...)
	}

	if status.Remediation != nil {
		requests = append(requests, status.Remediation.Requests...)
	}

	return requests
}

// findImpact returns the impact of spec in the entry of the type with the key entity, reason and agent, or nil.
func findImpact(spec *v1alpha1.IncidentSpec, entryType v1alpha1.IncidentType, entity, reason,
	agent string) *v1alpha1.Impact {
	for i := range spec.Incidents {
		if entry := &spec.Incidents[i]; entry.Type == entryType {
			for j := range entry.Impact {
				if impact := &entry.Impact[j]; impact.Entity == entity && impact.Reason == reason &&
					impact.Agent == agent {
					return impact
				}
			}
		}
	}

	return nil
}
