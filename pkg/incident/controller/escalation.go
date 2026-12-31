package controller

import (
	"context"
	"fmt"
	"slices"

	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// errNoAgent means that the controller has no agent for its copies: its identity is not a service account.
var errNoAgent = fmt.Errorf(
	"the incident controller has no agent: it does not run as a service account: %w",
	sharederrors.ErrInvalid,
)

// wantedCopies returns the apply of the copies of the Escalation requests of the stages, as entries of the copies.
func (r *Reconciler) wantedCopies(incident *incidentv1alpha1.Incident) ([]incidentv1alpha1.IncidentEntry, error) {
	var entries []incidentv1alpha1.IncidentEntry

	for _, request := range stageRequests(&incident.Status) {
		if request.Type != incidentv1alpha1.StageRequestEscalation {
			continue
		}

		next := incidentv1alpha1.CopyType(request.IncidentType)
		nextEntry := findEntry(incident.Spec.Incidents, next)

		switch {
		case r.agent == "":
			return nil, fmt.Errorf("failed to copy the impact %s of %s: %w", request.Reason, request.Agent, errNoAgent)
		case next == "":
			return nil, fmt.Errorf(
				"failed to copy the impact %s of %s: the entry type %s has no next scope",
				request.Reason,
				request.Agent,
				request.IncidentType,
			)
		case nextEntry == nil:
			return nil, fmt.Errorf(
				"failed to copy the impact %s of %s: the Incident has no entry %s",
				request.Reason,
				request.Agent,
				next,
			)
		}

		source := findImpact(incident.Spec.Incidents, request.IncidentType, request.Entity, request.Reason, request.Agent)
		if source == nil {
			return nil, fmt.Errorf(
				"failed to copy the impact %s of %s: the entry %s has no impact of the entity %q",
				request.Reason,
				request.Agent,
				request.IncidentType,
				request.Entity,
			)
		}

		current := request.Revision == source.Revision
		entries = r.withCopy(&incident.Spec, entries, next, source, current)
	}

	return entries, nil
}

// withCopy returns entries with the copy of source in the entry next: open while the source of a current request is.
func (r *Reconciler) withCopy(
	spec *incidentv1alpha1.IncidentSpec,
	entries []incidentv1alpha1.IncidentEntry,
	next incidentv1alpha1.IncidentType,
	source *incidentv1alpha1.Impact,
	current bool,
) []incidentv1alpha1.IncidentEntry {
	copied := findImpact(entries, next, source.Entity, source.Reason, r.agent)
	if copied == nil {
		stored := findImpact(spec.Incidents, next, source.Entity, source.Reason, r.agent)
		if stored == nil && !current {
			return entries
		}

		entries, copied = withImpact(entries, next, r.firstCopy(stored, source))
	}

	if !current {
		return entries
	}

	copied.Resolved = copied.Resolved && source.Resolved

	copyRevision := incidentv1alpha1.CopyRevision(spec, next, source.Entity, source.Reason)
	if copyRevision > copied.Revision {
		copied.Revision = copyRevision
		copied.ValidationTests = slices.Clone(source.ValidationTests)
	}

	return entries
}

// firstCopy returns the start of a wanted copy, resolved until a current request: the stored copy, or a new copy.
func (r *Reconciler) firstCopy(stored, source *incidentv1alpha1.Impact) incidentv1alpha1.Impact {
	if stored != nil {
		copied := stored.DeepCopy()
		copied.Resolved = true

		return *copied
	}

	var ladder []incidentv1alpha1.RecoveryStep

	for _, step := range source.RecoveryLadder {
		if step.Scope != incidentv1alpha1.ScopeDevice {
			ladder = append(ladder, step)
		}
	}

	return incidentv1alpha1.Impact{
		Entity:          source.Entity,
		Reason:          source.Reason,
		Agent:           r.agent,
		Resolved:        true,
		Revision:        1,
		ValidationTests: slices.Clone(source.ValidationTests),
		RecoveryLadder:  ladder,
	}
}

// withImpact returns entries with impact at the end of the entry of entryType, and a pointer to the added impact.
func withImpact(
	entries []incidentv1alpha1.IncidentEntry,
	entryType incidentv1alpha1.IncidentType,
	impact incidentv1alpha1.Impact,
) ([]incidentv1alpha1.IncidentEntry, *incidentv1alpha1.Impact) {
	entry := findEntry(entries, entryType)
	if entry == nil {
		entries = append(entries, incidentv1alpha1.IncidentEntry{Type: entryType})
		entry = &entries[len(entries)-1]
	}

	entry.Impact = append(entry.Impact, impact)

	return entries, &entry.Impact[len(entry.Impact)-1]
}

// copiesChanged reports whether spec does not have a copy of copies, or has it with another resolved or revision.
func copiesChanged(spec *incidentv1alpha1.IncidentSpec, copies []incidentv1alpha1.IncidentEntry) bool {
	for _, entry := range copies {
		for _, copied := range entry.Impact {
			stored := findImpact(spec.Incidents, entry.Type, copied.Entity, copied.Reason, copied.Agent)

			changed := stored == nil || stored.Resolved != copied.Resolved || stored.Revision != copied.Revision
			if changed {
				return true
			}
		}
	}

	return false
}

// escalate applies the copies as field manager escalation, on the read version.
func (r *Reconciler) escalate(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	copies []incidentv1alpha1.IncidentEntry,
) error {
	logger := klog.FromContext(ctx)
	nodeName := incident.Spec.NodeMeta.Name

	tracing.SetAnnotation(ctx, incident)

	spec := &incidentv1alpha1.IncidentSpec{Incidents: copies}

	if _, err := kubeclient.ApplySpec(ctx, r.client, incident, spec, escalationManager, true); err != nil {
		return fmt.Errorf("failed to apply the copies of node %s: %w", nodeName, err)
	}

	logger.V(2).Info("Applied the copies of the escalations",
		"node", nodeName)

	return nil
}

// stageRequests returns the requests of the statuses of the stages, in the order of the pipeline.
func stageRequests(status *incidentv1alpha1.IncidentStatus) []incidentv1alpha1.StageRequest {
	var requests []incidentv1alpha1.StageRequest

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

// findEntry returns the first entry of the type in entries, or nil.
func findEntry(
	entries []incidentv1alpha1.IncidentEntry,
	entryType incidentv1alpha1.IncidentType,
) *incidentv1alpha1.IncidentEntry {
	for i := range entries {
		if entries[i].Type == entryType {
			return &entries[i]
		}
	}

	return nil
}

// findImpact returns the impact of entries in the entry of the type with the key entity, reason and agent, or nil.
func findImpact(
	entries []incidentv1alpha1.IncidentEntry,
	entryType incidentv1alpha1.IncidentType,
	entity string,
	reason string,
	agent string,
) *incidentv1alpha1.Impact {
	for i := range entries {
		entry := &entries[i]
		if entry.Type != entryType {
			continue
		}

		for j := range entry.Impact {
			impact := &entry.Impact[j]

			sameKey := impact.Entity == entity && impact.Reason == reason && impact.Agent == agent
			if sameKey {
				return impact
			}
		}
	}

	return nil
}
