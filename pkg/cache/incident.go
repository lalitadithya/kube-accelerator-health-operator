package cache

import (
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	toolscache "k8s.io/client-go/tools/cache"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// Incident returns the identity, the generation, the trace annotation and all the conditions of incident.
func Incident(incident *v1alpha1.Incident) *v1alpha1.Incident {
	return &v1alpha1.Incident{
		TypeMeta: incident.TypeMeta,
		ObjectMeta: metav1.ObjectMeta{
			Name:              incident.Name,
			UID:               incident.UID,
			ResourceVersion:   incident.ResourceVersion,
			Generation:        incident.Generation,
			DeletionTimestamp: incident.DeletionTimestamp,
			Annotations:       tracing.OnlyAnnotation(incident.Annotations),
		},
		Status: v1alpha1.IncidentStatus{Conditions: incident.Status.Conditions},
	}
}

// ownFinalizer returns a list with only finalizer when finalizers has it, else nil.
func ownFinalizer(finalizers []string, finalizer string) []string {
	for _, f := range finalizers {
		if f == finalizer {
			return []string{finalizer}
		}
	}

	return nil
}

// transformIncident returns the cache transform that replaces each Incident with the part that keep returns.
func transformIncident(keep func(*v1alpha1.Incident) *v1alpha1.Incident) toolscache.TransformFunc {
	return func(obj any) (any, error) {
		incident, ok := obj.(*v1alpha1.Incident)
		if !ok {
			return nil, fmt.Errorf("expected an Incident, got %T", obj)
		}

		return keep(incident), nil
	}
}

// QuarantineIncident returns the part of incident that the quarantine reads: creation, finalizer, failures, section.
func QuarantineIncident(incident *v1alpha1.Incident) *v1alpha1.Incident {
	kept := Incident(incident)
	kept.CreationTimestamp = incident.CreationTimestamp
	kept.Finalizers = ownFinalizer(incident.Finalizers, v1alpha1.QuarantineFinalizer)
	kept.Spec.Incidents = incident.Spec.Incidents
	kept.Status.Quarantine = incident.Status.Quarantine

	return kept
}

// DrainerIncident returns the part of incident that the drainer reads: the creation, the failures and the section.
func DrainerIncident(incident *v1alpha1.Incident) *v1alpha1.Incident {
	kept := Incident(incident)
	kept.CreationTimestamp = incident.CreationTimestamp
	kept.Spec.Incidents = incident.Spec.Incidents
	kept.Status.Drain = incident.Status.Drain

	return kept
}

// RemediationIncident returns the part of incident that the remediation reads: the failures and the section.
func RemediationIncident(incident *v1alpha1.Incident) *v1alpha1.Incident {
	kept := Incident(incident)
	kept.Spec.Incidents = incident.Spec.Incidents
	kept.Status.Remediation = incident.Status.Remediation

	return kept
}

// RevalidationIncident returns the part of incident that the revalidation reads: the failures and the section.
func RevalidationIncident(incident *v1alpha1.Incident) *v1alpha1.Incident {
	kept := Incident(incident)
	kept.Spec.Incidents = incident.Spec.Incidents
	kept.Status.Revalidation = incident.Status.Revalidation

	return kept
}

// ttlIncident returns the part of incident that the rules and the collector of the TTL controller read.
func ttlIncident(incident *v1alpha1.Incident) *v1alpha1.Incident {
	kept := Incident(incident)
	kept.CreationTimestamp = incident.CreationTimestamp
	kept.Spec.NodeUID = incident.Spec.NodeUID

	for _, entry := range incident.Spec.Incidents {
		kept.Spec.Incidents = append(kept.Spec.Incidents, v1alpha1.IncidentEntry{Type: entry.Type,
			Status: entry.Status, LastTransitionTime: entry.LastTransitionTime})
	}

	return kept
}

// nodeConditionsIncident returns what the node condition controller reads of incident, with the first step of a ladder.
func nodeConditionsIncident(incident *v1alpha1.Incident) *v1alpha1.Incident {
	kept := Incident(incident)
	kept.Finalizers = ownFinalizer(incident.Finalizers, v1alpha1.NodeConditionsFinalizer)

	for _, entry := range incident.Spec.Incidents {
		cached := v1alpha1.IncidentEntry{Type: entry.Type, Status: entry.Status, Message: entry.Message}

		for _, impact := range entry.Impact {
			cachedImpact := v1alpha1.Impact{Selector: impact.Selector, Reasons: impact.Reasons}
			if len(impact.RecoveryLadder) > 0 {
				cachedImpact.RecoveryLadder = []v1alpha1.RecoveryStep{{Action: impact.RecoveryLadder[0].Action}}
			}

			cached.Impact = append(cached.Impact, cachedImpact)
		}

		kept.Spec.Incidents = append(kept.Spec.Incidents, cached)
	}

	return kept
}
