package controller

import (
	"context"
	"fmt"
	"slices"

	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// resolvable is the check of case 3: an open impact with tests in the selected entry, Remediated Succeeded, no pause.
func resolvable(incident *v1alpha1.Incident) bool {
	entry := stage.SelectedEntry(&incident.Spec)

	return entry != nil && !incident.Spec.ResponsePaused &&
		stage.Reports(incident, v1alpha1.ConditionRemediated, v1alpha1.ReasonSucceeded) &&
		slices.ContainsFunc(entry.Impact, func(impact v1alpha1.Impact) bool {
			return !impact.Resolved && len(impact.ValidationTests) > 0
		})
}

// resolve is case 3: it applies resolved to the open impacts with tests of the selected entry, on the read version.
func (r *Reconciler) resolve(ctx context.Context, incident *v1alpha1.Incident) error {
	entryType := stage.SelectedEntry(&incident.Spec).Type

	tracing.SetAnnotation(ctx, incident)

	spec := &v1alpha1.IncidentSpec{Incidents: intent(&incident.Spec)}
	if _, err := kubeclient.ApplySpec(ctx, r.client, incident, spec, Name, true); err != nil {
		return fmt.Errorf("failed to resolve the impacts of the failure %s of node %s: %w", entryType,
			v1alpha1.NodeName(&incident.Spec), err)
	}

	klog.FromContext(ctx).V(2).Info("Resolved the impacts that the validation ended", "node",
		v1alpha1.NodeName(&incident.Spec), "failure", entryType)

	return nil
}

// intent returns the apply of the resolve: the impacts with tests of the selected entry, and each resolved one again.
func intent(spec *v1alpha1.IncidentSpec) []v1alpha1.IncidentEntry {
	selected := stage.SelectedEntry(spec).Type

	var entries []v1alpha1.IncidentEntry

	for _, entry := range spec.Incidents {
		var resolved []v1alpha1.Impact

		for _, impact := range entry.Impact {
			if len(impact.ValidationTests) > 0 && (impact.Resolved || entry.Type == selected) {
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
