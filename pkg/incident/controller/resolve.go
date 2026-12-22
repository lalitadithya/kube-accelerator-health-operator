package controller

import (
	"context"
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// resolvable is the check of case 3: Remediated Succeeded at the generation, no pause, and an open impact to resolve.
func (r *Reconciler) resolvable(incident *v1alpha1.Incident) bool {
	if stage.SelectedEntry(&incident.Spec) == nil || incident.Spec.ResponsePaused ||
		!stage.Reports(incident, v1alpha1.ConditionRemediated, v1alpha1.ReasonSucceeded) {
		return false
	}

	return slices.ContainsFunc(incident.Spec.Incidents, func(entry v1alpha1.IncidentEntry) bool {
		return slices.ContainsFunc(entry.Impact, func(impact v1alpha1.Impact) bool {
			return !impact.Resolved && r.resolves(incident, entry.Type, &impact)
		})
	})
}

// resolves reports whether the resolve ends an impact with tests: in the selected entry, or as the source of a copy.
func (r *Reconciler) resolves(incident *v1alpha1.Incident, entryType v1alpha1.IncidentType,
	impact *v1alpha1.Impact) bool {
	selected := stage.SelectedEntry(&incident.Spec).Type

	switch {
	case len(impact.ValidationTests) == 0 || r.isCopy(impact):
		return false
	case entryType == selected:
		return true
	}

	copied := findImpact(&incident.Spec, selected, impact.Entity, impact.Reason, r.agent)
	if nextTypes[entryType] != selected || copied == nil || copied.Resolved || len(copied.ValidationTests) == 0 {
		return false
	}

	return slices.Contains(stageRequests(&incident.Status), v1alpha1.StageRequest{
		Type: v1alpha1.StageRequestEscalation, IncidentType: entryType, Agent: impact.Agent, Entity: impact.Entity,
		Reason: impact.Reason})
}

// isCopy reports whether impact is a copy of the controller: its agent is the agent of the controller.
func (r *Reconciler) isCopy(impact *v1alpha1.Impact) bool {
	return r.agent != "" && impact.Agent == r.agent
}

// resolve is case 3: it applies resolved to the impacts that it ends, on the read version, and returns the reply.
func (r *Reconciler) resolve(ctx context.Context, incident *v1alpha1.Incident) (*unstructured.Unstructured, error) {
	entryType := stage.SelectedEntry(&incident.Spec).Type

	tracing.SetAnnotation(ctx, incident)

	spec := &v1alpha1.IncidentSpec{Incidents: r.intent(incident)}

	reply, err := kubeclient.ApplySpec(ctx, r.client, incident, spec, Name, true)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve the impacts of the failure %s of node %s: %w", entryType,
			v1alpha1.NodeName(&incident.Spec), err)
	}

	klog.FromContext(ctx).V(2).Info("Resolved the impacts that the validation ended", "node",
		v1alpha1.NodeName(&incident.Spec), "failure", entryType)

	return reply, nil
}

// intent returns the apply of the resolve: each impact that the resolve ends, and each resolved one with tests again.
func (r *Reconciler) intent(incident *v1alpha1.Incident) []v1alpha1.IncidentEntry {
	var entries []v1alpha1.IncidentEntry

	for _, entry := range incident.Spec.Incidents {
		var resolved []v1alpha1.Impact

		for _, impact := range entry.Impact {
			again := impact.Resolved && len(impact.ValidationTests) > 0 && !r.isCopy(&impact)
			if again || r.resolves(incident, entry.Type, &impact) {
				resolved = append(resolved, v1alpha1.Impact{Entity: impact.Entity, Reason: impact.Reason,
					Agent: impact.Agent, Resolved: true})
			}
		}

		if len(resolved) > 0 {
			entries = append(entries, v1alpha1.IncidentEntry{Type: entry.Type, Impact: resolved})
		}
	}

	return entries
}
