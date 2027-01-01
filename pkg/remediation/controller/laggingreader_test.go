package controller

import (
	"context"

	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// laggingReader reads the requests from a cache that stopped before the newest request, and the rest from suiteCache.
type laggingReader struct {
	// requests is the cache of the RemediationRequests and ValidationRequests, which no longer gets the events.
	requests ctrlcache.Cache
}

// Get reads a request from the stopped cache of the requests, and each other object from suiteCache.
func (r laggingReader) Get(
	ctx context.Context,
	key client.ObjectKey,
	obj client.Object,
	opts ...client.GetOption,
) error {
	switch obj.(type) {
	case *incidentv1alpha1.RemediationRequest, *incidentv1alpha1.ValidationRequest:
		return r.requests.Get(ctx, key, obj, opts...)
	}

	return suiteCache.Get(ctx, key, obj, opts...)
}

// List lists the requests from the stopped cache of the requests, and each other kind from suiteCache.
func (r laggingReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	switch list.(type) {
	case *incidentv1alpha1.RemediationRequestList, *incidentv1alpha1.ValidationRequestList:
		return r.requests.List(ctx, list, opts...)
	}

	return suiteCache.List(ctx, list, opts...)
}
