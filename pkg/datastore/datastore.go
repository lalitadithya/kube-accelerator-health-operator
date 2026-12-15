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

	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// IncidentStore is the Incidents, as a stage of the pipeline reads them. The
// stages will write their progress through it too.
type IncidentStore interface {
	// Source is the source of the reconcile requests of a stage: a request
	// with the name of each Incident when the stage starts, and each time the
	// Incident changes or is deleted.
	Source() source.Source

	// Get returns the Incident with the given name, or nil when there is none.
	Get(ctx context.Context, name string) (*v1alpha1.Incident, error)
}
