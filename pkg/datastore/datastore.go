// Package datastore keeps the Incidents for the stages of the pipeline. A stage reads and writes the Incidents through
// an IncidentStore, so it does not depend on where they are. The Kubernetes store, the only store, keeps them as
// Incident objects. When the API server becomes the bottleneck, a database store can replace it with no change to the
// stages.
package datastore

import (
	"context"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// IncidentStore gives a stage of the pipeline the Incidents, and records the progress of the stage.
// NVSentinel: store-client/pkg/datastore/nodestore.go: NodeStore
type IncidentStore interface {
	// Source returns the source of the reconcile requests of a stage. It sends the name of each Incident when the
	// stage starts, and when the Incident changes or someone deletes it.
	// NVSentinel: store-client/pkg/datastore/nodestore.go: NodeStore.Watch
	Source() source.Source

	// Get returns the Incident with the given name, or nil when there is none.
	// NVSentinel: store-client/pkg/datastore/nodestore.go: NodeStore.View
	Get(ctx context.Context, name string) (*v1alpha1.Incident, error)

	// RecordQuarantine records the quarantine section and the condition Quarantined of an Incident that Get returned.
	// It changes no other field, so it does not conflict with a write of the spec, or of another stage. It fails when
	// the Incident is gone, or is another object with the same name. A condition with no type leaves out the
	// condition, and so removes the condition of the stage. Thus a stage records its section with its current
	// condition.
	// NVSentinel: store-client/pkg/datastore/nodestore.go: NodeStore.RecordQuarantine
	RecordQuarantine(ctx context.Context, incident *v1alpha1.Incident, quarantine *v1alpha1.QuarantineStatus,
		condition metav1.Condition) error

	// RecordDrain records the drain section and the condition Drained of an Incident that Get returned, as
	// RecordQuarantine does.
	// NVSentinel: store-client/pkg/datastore/nodestore.go: NodeStore.RecordDrain
	RecordDrain(ctx context.Context, incident *v1alpha1.Incident, drain *v1alpha1.DrainStatus,
		condition metav1.Condition) error

	// RecordRemediation records the remediation section and the condition Remediated of an Incident that Get
	// returned, as RecordQuarantine does.
	// NVSentinel: store-client/pkg/datastore/nodestore.go: NodeStore.RecordRemediation
	RecordRemediation(ctx context.Context, incident *v1alpha1.Incident, remediation *v1alpha1.RemediationStatus,
		condition metav1.Condition) error

	// RecordRevalidation records the revalidation section and the condition Revalidated of an Incident that Get
	// returned, as RecordQuarantine does.
	RecordRevalidation(ctx context.Context, incident *v1alpha1.Incident, revalidation *v1alpha1.RevalidationStatus,
		condition metav1.Condition) error

	// SetQuarantineFinalizer adds the finalizer of the quarantine stage to an Incident that Get returned, or removes
	// it. Thus a deleted Incident stays until its quarantine ends. It changes no other finalizer, so it does not
	// conflict with another write.
	SetQuarantineFinalizer(ctx context.Context, incident *v1alpha1.Incident, present bool) error
}
