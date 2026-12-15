package datastore

import (
	"context"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// kubernetesStore keeps the Incidents as Incident objects. It reads them from
// the informer cache of the manager, which the source of the store starts.
type kubernetesStore struct {
	cache cache.Cache
}

// NewKubernetesStore returns an IncidentStore that reads the Incident objects
// through c, the cache of the manager of the stage.
func NewKubernetesStore(c cache.Cache) IncidentStore {
	return &kubernetesStore{cache: c}
}

// Source watches the Incident objects: it sends a request for each Incident
// when the informer starts, and on each change.
func (s *kubernetesStore) Source() source.Source {
	return source.Kind(s.cache, &v1alpha1.Incident{}, &handler.TypedEnqueueRequestForObject[*v1alpha1.Incident]{})
}

// Get reads the Incident from the cache.
func (s *kubernetesStore) Get(ctx context.Context, name string) (*v1alpha1.Incident, error) {
	incident := &v1alpha1.Incident{}

	err := s.cache.Get(ctx, client.ObjectKey{Name: name}, incident)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}

	if err != nil {
		return nil, err
	}

	return incident, nil
}
