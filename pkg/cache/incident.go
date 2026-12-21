package cache

import (
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// incidentTransform keeps of an Incident the fields that any controller reads.
func incidentTransform(obj any) (any, error) {
	incident, ok := obj.(*v1alpha1.Incident)
	if !ok {
		return nil, fmt.Errorf("expected an Incident, got %T", obj)
	}

	return &v1alpha1.Incident{
		TypeMeta: incident.TypeMeta,
		ObjectMeta: metav1.ObjectMeta{
			// needed by quarantine, drainer, remediation, TTL, node conditions and incident: the identity
			Name:            incident.Name,
			UID:             incident.UID,
			ResourceVersion: incident.ResourceVersion,
			// needed by quarantine, drainer, remediation, TTL and incident: the generation of the plans and conditions
			Generation: incident.Generation,
			// needed by drainer (the timeouts), TTL (the age limit) and the stage metrics
			CreationTimestamp: incident.CreationTimestamp,
			// needed by quarantine, drainer, remediation, TTL, node conditions and incident: a deleted Incident
			DeletionTimestamp: incident.DeletionTimestamp,
			// needed by node conditions: its own finalizer
			Finalizers: ownFinalizer(incident.Finalizers, v1alpha1.NodeConditionsFinalizer),
			// needed by quarantine, drainer, remediation, TTL, node conditions and incident: the trace of a pass
			Annotations: tracing.OnlyAnnotation(incident.Annotations),
		},
		Spec: v1alpha1.IncidentSpec{
			// needed by quarantine, drainer, remediation and incident: the pause of the response, a precondition
			ResponsePaused: incident.Spec.ResponsePaused,
			// needed by quarantine, drainer, remediation, TTL, node conditions and incident: the failures
			Incidents: incident.Spec.Incidents,
			// needed by quarantine, drainer, remediation, TTL and node conditions: the Node, also for the index
			NodeMeta: incident.Spec.NodeMeta,
		},
		Status: v1alpha1.IncidentStatus{
			// needed by quarantine, drainer, remediation, TTL and incident: the conditions of the stages
			Conditions: incident.Status.Conditions,
			// needed by quarantine
			Quarantine: incident.Status.Quarantine,
			// needed by drainer
			Drain: incident.Status.Drain,
			// needed by remediation
			Remediation: incident.Status.Remediation,
		},
	}, nil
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
