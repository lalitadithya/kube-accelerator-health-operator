package controller

import (
	"context"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// incidentKind is the kind of the Incidents in the owner references, in each API group that serves them.
const incidentKind = "Incident"

// incidentOfRequest returns the request of the Incident that controls a RemediationRequest or a ValidationRequest.
func incidentOfRequest(_ context.Context, obj client.Object) []reconcile.Request {
	owner := metav1.GetControllerOf(obj)
	if owner == nil || owner.Kind != incidentKind {
		return nil
	}

	return []reconcile.Request{stage.IncidentRequest(owner.Name)}
}
