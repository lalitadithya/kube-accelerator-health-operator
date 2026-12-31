package framework

import (
	"context"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// retryClient writes again after a transient error of the API server, as a plugin does after a requeue. It reads once.
type retryClient struct {
	client.Client
}

// Apply implements client.Writer.
func (c retryClient) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
	return retryTransient(func() error {
		return c.Client.Apply(ctx, obj, opts...)
	})
}

// Create implements client.Writer.
func (c retryClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	return retryTransient(func() error {
		return c.Client.Create(ctx, obj, opts...)
	})
}

// Delete implements client.Writer.
func (c retryClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	return retryTransient(func() error {
		return c.Client.Delete(ctx, obj, opts...)
	})
}

// Update implements client.Writer.
func (c retryClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	return retryTransient(func() error {
		return c.Client.Update(ctx, obj, opts...)
	})
}

// Patch implements client.Writer.
func (c retryClient) Patch(
	ctx context.Context,
	obj client.Object,
	patch client.Patch,
	opts ...client.PatchOption,
) error {
	return retryTransient(func() error {
		return c.Client.Patch(ctx, obj, patch, opts...)
	})
}

// DeleteAllOf implements client.Writer.
func (c retryClient) DeleteAllOf(ctx context.Context, obj client.Object, opts ...client.DeleteAllOfOption) error {
	return retryTransient(func() error {
		return c.Client.DeleteAllOf(ctx, obj, opts...)
	})
}

// Status implements client.StatusClient.
func (c retryClient) Status() client.SubResourceWriter {
	return c.SubResource("status")
}

// SubResource implements client.SubResourceClientConstructor.
func (c retryClient) SubResource(subResource string) client.SubResourceClient {
	return retrySubResourceClient{SubResourceClient: c.Client.SubResource(subResource)}
}

// retryTransient runs write, and runs it again after a transient error of the API server, with 10 seconds of waits.
func retryTransient(write func() error) error {
	backoff := wait.Backoff{Duration: transientWait, Steps: transientTries}

	return retry.OnError(backoff, transientError, write)
}

// transientError reports whether err is a timeout, an internal error, too many requests or an unavailable service.
func transientError(err error) bool {
	return apierrors.IsServerTimeout(err) || apierrors.IsTimeout(err) || apierrors.IsInternalError(err) ||
		apierrors.IsTooManyRequests(err) || apierrors.IsServiceUnavailable(err)
}
