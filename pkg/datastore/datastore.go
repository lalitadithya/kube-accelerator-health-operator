// Package datastore keeps the Incidents for the stages of the pipeline. A stage
// reads the Incidents through an IncidentStore, so that it does not depend on
// where they are kept.
//
// The Kubernetes store keeps them as Incident objects, and is the only store.
// A database store, such as the MongoDB store of NVSentinel, can keep them
// when the API server becomes the bottleneck, with no change to the stages: it
// sends the reconcile requests from a change stream through a channel source,
// as the fault-remediation of NVSentinel does.
package datastore

import (
	"context"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// IncidentStore is the Incidents, as a stage of the pipeline reads them and
// writes its progress.
type IncidentStore interface {
	// Source is the source of the reconcile requests of a stage: a request
	// with the name of each Incident when the stage starts, and each time the
	// Incident changes or is deleted.
	Source() source.Source

	// Get returns the Incident with the given name, or nil when there is none.
	Get(ctx context.Context, name string) (*v1alpha1.Incident, error)

	// RecordQuarantine records the quarantine of the node of an Incident that
	// Get returned: the quarantine section of its status, and the condition
	// Quarantined. It changes no other field, so it does not conflict with a
	// write of the spec, or of the section of another stage. It fails when the
	// Incident is gone, or is another object with the same name. It is the
	// RecordQuarantine of the NodeStore of NVSentinel.
	RecordQuarantine(ctx context.Context, incident *v1alpha1.Incident, quarantine *v1alpha1.QuarantineStatus,
		condition metav1.Condition) error

	// RecordDrain records the drain of the node of an Incident that Get
	// returned: the drain section of its status, and the condition Drained,
	// as RecordQuarantine does for the quarantine. It is the RecordDrain of
	// the NodeStore of NVSentinel.
	RecordDrain(ctx context.Context, incident *v1alpha1.Incident, drain *v1alpha1.DrainStatus,
		condition metav1.Condition) error

	// RecordRemediation records the remediation of the node of an Incident
	// that Get returned: the remediation section of its status, and the
	// condition Remediated, as RecordQuarantine does for the quarantine. It
	// is the RecordRemediation of the NodeStore of NVSentinel.
	RecordRemediation(ctx context.Context, incident *v1alpha1.Incident, remediation *v1alpha1.RemediationStatus,
		condition metav1.Condition) error

	// RecordRevalidation records the validation of the node of an Incident
	// that Get returned, after its failures: the revalidation section of
	// its status, and the condition Revalidated, as RecordQuarantine does for
	// the quarantine. It writes with a field manager of its own, so that it
	// does not remove the remediation section, which the same stage writes.
	RecordRevalidation(ctx context.Context, incident *v1alpha1.Incident, revalidation *v1alpha1.RevalidationStatus,
		condition metav1.Condition) error

	// SetQuarantineFinalizer adds the finalizer of the quarantine stage to an
	// Incident that Get returned, or removes it, so that a deleted Incident
	// stays until its quarantine ends. It fails with a conflict when the
	// Incident changed after Get read it.
	SetQuarantineFinalizer(ctx context.Context, incident *v1alpha1.Incident, present bool) error
}
