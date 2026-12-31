package controller

import (
	"context"
	"fmt"

	batchv1 "k8s.io/api/batch/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/validationtests"
)

// testObjects reads the test objects from the cache: a Job as the cache keeps it, and a runner object.
type testObjects struct {
	// cache is the cache of the test objects.
	cache client.Reader
	// newObjects are the test objects that the reconciles created: a read from the cache removes an object.
	newObjects *newObjects
}

// Get reads the test object of key from the cache into obj, an Unstructured with the kind of the test object.
func (t testObjects) Get(
	ctx context.Context,
	key client.ObjectKey,
	obj client.Object,
	opts ...client.GetOption,
) error {
	testObject, isUnstructured := obj.(*unstructured.Unstructured)
	if !isUnstructured {
		return t.cache.Get(ctx, key, obj, opts...)
	}

	gvk := testObject.GroupVersionKind()
	cachedObject := cachedType(gvk)

	isRunnerKind := cachedObject == nil
	if isRunnerKind {
		cachedObject = testObject
	}

	if err := t.cache.Get(ctx, key, cachedObject, opts...); err != nil {
		return fmt.Errorf("failed to read %s %s from the cache: %w", gvk.Kind, key.Name, err)
	}

	t.newObjects.found(key.Name)

	if isRunnerKind {
		return nil
	}

	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(cachedObject)
	if err != nil {
		return fmt.Errorf("failed to convert %s %s: %w", gvk.Kind, key.Name, err)
	}

	testObject.SetUnstructuredContent(content)
	testObject.SetGroupVersionKind(gvk)

	return nil
}

// List lists from the cache, as no reconcile lists the test objects.
func (t testObjects) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return t.cache.List(ctx, list, opts...)
}

// cachedType returns an empty object of the type that the cache keeps for a Job, and nil for a runner kind.
func cachedType(gvk schema.GroupVersionKind) client.Object {
	if gvk == validationtests.JobGVK {
		return &batchv1.Job{}
	}

	return nil
}
