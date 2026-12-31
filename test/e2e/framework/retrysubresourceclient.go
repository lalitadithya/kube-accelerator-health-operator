package framework

import (
	"context"

	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// retrySubResourceClient writes a subresource again after a transient error of the API server, as [retryClient] does.
type retrySubResourceClient struct {
	client.SubResourceClient
}

// Create implements client.SubResourceWriter.
func (c retrySubResourceClient) Create(
	ctx context.Context,
	obj client.Object,
	subResource client.Object,
	opts ...client.SubResourceCreateOption,
) error {
	return retryTransient(func() error {
		return c.SubResourceClient.Create(ctx, obj, subResource, opts...)
	})
}

// Update implements client.SubResourceWriter.
func (c retrySubResourceClient) Update(
	ctx context.Context,
	obj client.Object,
	opts ...client.SubResourceUpdateOption,
) error {
	return retryTransient(func() error {
		return c.SubResourceClient.Update(ctx, obj, opts...)
	})
}

// Patch implements client.SubResourceWriter.
func (c retrySubResourceClient) Patch(
	ctx context.Context,
	obj client.Object,
	patch client.Patch,
	opts ...client.SubResourcePatchOption,
) error {
	return retryTransient(func() error {
		return c.SubResourceClient.Patch(ctx, obj, patch, opts...)
	})
}

// Apply implements client.SubResourceWriter.
func (c retrySubResourceClient) Apply(
	ctx context.Context,
	obj runtime.ApplyConfiguration,
	opts ...client.SubResourceApplyOption,
) error {
	return retryTransient(func() error {
		return c.SubResourceClient.Apply(ctx, obj, opts...)
	})
}
