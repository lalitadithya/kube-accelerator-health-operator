package kubeclient

// This file reads and creates the objects that an object of the pipeline controls. Examples are the requests of an
// Incident, and the test resources of a ValidationRequest. It works for every kind of object, and uses server-side
// apply in place of a create.

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// ErrOwnerMismatch reports that an object with the name exists, and that the owner does not control it. An example is
// the request of an earlier Incident that the garbage collector has not deleted yet. Callers keep that object and
// wait.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: ErrMaintenanceCRTargetMismatch
var ErrOwnerMismatch = errors.New("another object controls the existing object")

// ErrUnverified reports that ApplyControlled could not read the object with the name to check what controls it.
// Callers handle it as [ErrOwnerMismatch].
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: ErrMaintenanceCRUnverified
var ErrUnverified = errors.New("the existing object could not be verified")

// IsCollision reports whether err says that another object holds, or can hold, the name. The call then created
// nothing, and the caller waits and tries again.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: IsMaintenanceCRCollision
func IsCollision(err error) bool {
	return errors.Is(err, ErrOwnerMismatch) || errors.Is(err, ErrUnverified)
}

// Object is a client.Object that copies itself into another object of its type, as the generated DeepCopyInto does.
type Object[T any] interface {
	client.Object
	DeepCopyInto(T)
}

// ApplyControlled creates obj with a server-side apply of the field manager fieldOwner, and reports whether it created
// obj. obj must carry the controller reference of owner. It adopts an object with the name of obj that owner
// controls: it copies that object into obj with no write, so a pass after a crash finds its object.
//
// It never applies over an object that another object controls: it reads the name from live, the API server, first,
// because the cache can lag. It returns [ErrOwnerMismatch] when another object controls the name, and
// [ErrUnverified] when it cannot read the object. The apply does not force: it fails on an object that another writer
// creates after the read.
//
// A new object carries the trace context of the pass that creates it, in the annotation of package tracing. The span
// of the pass gets an event. A remediation plugin continues the trace from a RemediationRequest. An adopted object
// keeps its annotation, so a pass never writes it again.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient.createOrReuseMaintenanceCR
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: checkExistingMaintenanceCR
func ApplyControlled[T Object[T]](ctx context.Context, c client.Client, live client.Reader, owner client.Object,
	obj T, fieldOwner string) (bool, error) {
	kind := kindOf(obj)
	existing := newObject(obj)

	err := live.Get(ctx, client.ObjectKeyFromObject(obj), existing)
	if err == nil {
		if !metav1.IsControlledBy(existing, owner) {
			return false, fmt.Errorf("%w: %s %s is not controlled by %s %s", ErrOwnerMismatch, kind, obj.GetName(),
				kindOf(owner), owner.GetName())
		}

		existing.DeepCopyInto(obj)

		return false, nil
	}

	if !apierrors.IsNotFound(err) {
		return false, fmt.Errorf("%w: reading %s %s: %w", ErrUnverified, kind, obj.GetName(), err)
	}

	span := trace.SpanFromContext(ctx)
	if span.SpanContext().IsValid() {
		tracing.SetAnnotation(ctx, obj)
	}

	apply, err := applyConfiguration(c, obj)
	if err != nil {
		return false, err
	}

	if err := c.Apply(ctx, client.ApplyConfigurationFromUnstructured(apply),
		client.FieldOwner(fieldOwner)); err != nil {
		return false, fmt.Errorf("failed to create %s %s: %w", kind, obj.GetName(), err)
	}

	klog.FromContext(ctx).V(4).Info("Applied the object", "kind", kind, "name", obj.GetName())
	span.AddEvent("object.created", trace.WithAttributes(attribute.String("k8s.object.kind", kind),
		attribute.String("k8s.object.name", obj.GetName())))

	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(apply.Object, obj); err != nil {
		return true, fmt.Errorf("failed to read the %s %s that the apply created: %w", kind, obj.GetName(), err)
	}

	return true, nil
}

// applyConfiguration returns obj as the configuration of an apply that creates it: its kind, and its fields with no
// creation time and no status.
func applyConfiguration(c client.Client, obj client.Object) (*unstructured.Unstructured, error) {
	gvk, err := apiutil.GVKForObject(obj, c.Scheme())
	if err != nil {
		return nil, fmt.Errorf("failed to find the kind of %s: %w", obj.GetName(), err)
	}

	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		return nil, fmt.Errorf("failed to convert %s %s: %w", gvk.Kind, obj.GetName(), err)
	}

	apply := &unstructured.Unstructured{Object: content}
	apply.SetGroupVersionKind(gvk)
	unstructured.RemoveNestedField(apply.Object, "metadata", "creationTimestamp")
	unstructured.RemoveNestedField(apply.Object, "status")

	return apply, nil
}

// GetCachedOrLive reads the object of key into obj from cache, and from live, the API server, when cache does not have
// it. The cache can lag an object that the last pass created, or a node that just joined the cluster. It reports
// whether the object exists.
func GetCachedOrLive(ctx context.Context, cache, live client.Reader, key client.ObjectKey,
	obj client.Object) (bool, error) {
	err := cache.Get(ctx, key, obj)
	if apierrors.IsNotFound(err) {
		err = live.Get(ctx, key, obj)
	}

	if apierrors.IsNotFound(err) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("failed to get %s %s: %w", kindOf(obj), key.Name, err)
	}

	return true, nil
}

// newObject returns an empty object of the type and the kind of like, to read an object into.
func newObject[T client.Object](like T) T {
	fresh := reflect.New(reflect.TypeOf(like).Elem()).Interface().(T)
	fresh.GetObjectKind().SetGroupVersionKind(like.GetObjectKind().GroupVersionKind())

	return fresh
}

// kindOf returns the kind of obj for the messages: the kind that obj carries, such as the kind of an unstructured
// object, else the name of its Go type.
func kindOf(obj client.Object) string {
	if kind := obj.GetObjectKind().GroupVersionKind().Kind; kind != "" {
		return kind
	}

	return reflect.TypeOf(obj).Elem().Name()
}
