package controller

import (
	"context"
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// resolvable is the check of case 3: Remediated Succeeded at the generation, no pause, and an open impact to resolve.
func (r *Reconciler) resolvable(incident *incidentv1alpha1.Incident) bool {
	noSelectedEntry := stage.SelectedEntry(&incident.Spec) == nil
	remediated := stage.Reports(incident, incidentv1alpha1.ConditionRemediated, incidentv1alpha1.ReasonSucceeded)

	if noSelectedEntry || incident.Spec.ResponsePaused || !remediated {
		return false
	}

	for _, entry := range incident.Spec.Incidents {
		for _, impact := range entry.Impact {
			if !impact.Resolved && r.resolves(incident, entry.Type, &impact) {
				return true
			}
		}
	}

	return false
}

// resolves reports whether the resolve ends an impact with tests: in the selected entry, or as the source of a copy.
func (r *Reconciler) resolves(
	incident *incidentv1alpha1.Incident,
	entryType incidentv1alpha1.IncidentType,
	impact *incidentv1alpha1.Impact,
) bool {
	selectedType := stage.SelectedEntry(&incident.Spec).Type

	switch {
	case len(impact.ValidationTests) == 0 || r.isCopy(impact):
		return false
	case entryType == selectedType:
		return true
	}

	copied := findImpact(incident.Spec.Incidents, selectedType, impact.Entity, impact.Reason, r.agent)
	escalatesToSelected := incidentv1alpha1.CopyType(entryType) == selectedType
	openCopyWithTests := copied != nil && !copied.Resolved && len(copied.ValidationTests) > 0

	if !escalatesToSelected || !openCopyWithTests {
		return false
	}

	escalationRequest := incidentv1alpha1.StageRequest{
		Type:         incidentv1alpha1.StageRequestEscalation,
		IncidentType: entryType,
		Agent:        impact.Agent,
		Entity:       impact.Entity,
		Reason:       impact.Reason,
		ReopenCount:  impact.ReopenCount,
	}

	return slices.Contains(stageRequests(&incident.Status), escalationRequest)
}

// isCopy reports whether impact is a copy of the controller: its agent is the agent of the controller.
func (r *Reconciler) isCopy(impact *incidentv1alpha1.Impact) bool {
	return r.agent != "" && impact.Agent == r.agent
}

// resolve is case 3: it applies resolved to the impacts that it ends, on the read version, and returns the reply.
func (r *Reconciler) resolve(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
) (*unstructured.Unstructured, error) {
	logger := klog.FromContext(ctx)
	nodeName := incidentv1alpha1.NodeName(&incident.Spec)
	entryType := stage.SelectedEntry(&incident.Spec).Type

	tracing.SetAnnotation(ctx, incident)

	spec := &incidentv1alpha1.IncidentSpec{Incidents: r.resolvedEntries(incident)}

	reply, err := kubeclient.ApplySpec(ctx, r.client, incident, spec, Name, true)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve the impacts of the entry %s of node %s: %w", entryType, nodeName, err)
	}

	logger.V(2).Info("Resolved the impacts that the validation ended",
		"node", nodeName,
		"entryType", entryType)

	return reply, nil
}

// resolvedEntries returns the apply of the resolve: each impact that it ends, and each resolved one with tests again.
func (r *Reconciler) resolvedEntries(incident *incidentv1alpha1.Incident) []incidentv1alpha1.IncidentEntry {
	var entries []incidentv1alpha1.IncidentEntry

	for _, entry := range incident.Spec.Incidents {
		var resolved []incidentv1alpha1.Impact

		for _, impact := range entry.Impact {
			keepResolved := impact.Resolved && len(impact.ValidationTests) > 0 && !r.isCopy(&impact)
			if keepResolved || r.resolves(incident, entry.Type, &impact) {
				resolved = append(resolved, incidentv1alpha1.Impact{
					Entity:   impact.Entity,
					Reason:   impact.Reason,
					Agent:    impact.Agent,
					Resolved: true,
				})
			}
		}

		if len(resolved) > 0 {
			entries = append(entries, incidentv1alpha1.IncidentEntry{Type: entry.Type, Impact: resolved})
		}
	}

	return entries
}
