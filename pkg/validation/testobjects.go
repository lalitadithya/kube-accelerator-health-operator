package validation

import (
	"context"
	"fmt"
	"sync"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// cacheLagLimit is the longest time after its create in which a test object that the cache lacks still runs.
const cacheLagLimit = time.Minute

// newObjects holds the test objects that the passes created, until a read finds them in the cache.
type newObjects struct {
	// mu locks created.
	mu sync.Mutex
	// created holds the time of the create of each test object, by name.
	created map[string]time.Time
}

// testObjects reads the test objects from the cache: a Job and a Pod as the cache keeps them, and a runner object.
type testObjects struct {
	// cache is the cache of the test objects.
	cache client.Reader
	// newObjects are the test objects that the passes created: a read from the cache removes an object.
	newObjects *newObjects
}

// add records the create of the test object name, and forgets each object that the cache lacks past cacheLagLimit.
func (n *newObjects) add(name string) {
	n.mu.Lock()
	defer n.mu.Unlock()

	now := time.Now()

	for createdName, created := range n.created {
		if now.Sub(created) > cacheLagLimit {
			delete(n.created, createdName)
		}
	}

	n.created[name] = now
}

// found records that the cache has the test object name.
func (n *newObjects) found(name string) {
	n.mu.Lock()
	defer n.mu.Unlock()

	delete(n.created, name)
}

// notCachedYet reports whether a pass created the object name within cacheLagLimit, and the cache lacked it since.
func (n *newObjects) notCachedYet(name string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()

	created, isNew := n.created[name]

	return isNew && time.Since(created) <= cacheLagLimit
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

// List lists from the cache, as no pass lists the test objects.
func (t testObjects) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return t.cache.List(ctx, list, opts...)
}

// cachedType returns an empty object of the type that the cache keeps for a Job or a Pod, and nil for a runner kind.
func cachedType(gvk schema.GroupVersionKind) client.Object {
	switch gvk {
	case jobGVK:
		return &batchv1.Job{}
	case podGVK:
		return &corev1.Pod{}
	}

	return nil
}
