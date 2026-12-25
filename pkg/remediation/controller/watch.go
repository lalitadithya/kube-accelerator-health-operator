package controller

import (
	"context"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/remediationrequests"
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

	return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: owner.Name}}}
}

// countEnd counts a RemediationRequest that ends in the update, by its action and its state, and lets each update pass.
func countEnd(updateEvent event.UpdateEvent) bool {
	oldRequest, oldOK := updateEvent.ObjectOld.(*incidentv1alpha1.RemediationRequest)
	newRequest, newOK := updateEvent.ObjectNew.(*incidentv1alpha1.RemediationRequest)

	if !oldOK || !newOK {
		return true
	}

	before, _ := remediationrequests.StateOf(oldRequest)
	after, _ := remediationrequests.StateOf(newRequest)

	ended := before == remediationrequests.StateInProgress && after != remediationrequests.StateInProgress
	if ended {
		requestEnds.WithLabelValues(newRequest.Spec.RecoveryAction, string(after)).Inc()
	}

	return true
}

// remediationInputsDiffer reports whether two versions of an Incident differ in a field that the remediation reads.
func remediationInputsDiffer(oldIncident, newIncident *incidentv1alpha1.Incident) bool {
	conditionsChanged := stage.ConditionsDiffer(
		oldIncident,
		newIncident,
		incidentv1alpha1.ConditionLogCollected,
		conditionType,
	)
	sectionChanged := !apiequality.Semantic.DeepEqual(oldIncident.Status.Remediation, newIncident.Status.Remediation)

	return stage.GenerationOrDeleteDiffers(oldIncident, newIncident) || conditionsChanged || sectionChanged
}
