package controller

import (
	"context"

	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// laggingReader reads the DrainRequests from a cache that stopped before the newest request, and the rest from fresh.
type laggingReader struct {
	// drainRequests is the cache of the DrainRequests, which no longer gets the events.
	drainRequests ctrlcache.Cache
	// fresh is the cache of the other objects, which gets the events.
	fresh ctrlcache.Cache
}

// Get reads a DrainRequest from the stopped cache, and each other object from the fresh cache.
func (r laggingReader) Get(
	ctx context.Context,
	key client.ObjectKey,
	obj client.Object,
	opts ...client.GetOption,
) error {
	if _, ok := obj.(*incidentv1alpha1.DrainRequest); ok {
		return r.drainRequests.Get(ctx, key, obj, opts...)
	}

	return r.fresh.Get(ctx, key, obj, opts...)
}

// List lists the DrainRequests from the stopped cache, and each other kind from the fresh cache.
func (r laggingReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*incidentv1alpha1.DrainRequestList); ok {
		return r.drainRequests.List(ctx, list, opts...)
	}

	return r.fresh.List(ctx, list, opts...)
}
