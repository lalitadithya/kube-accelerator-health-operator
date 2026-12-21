package kubeclient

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

// ErrOwnerMismatch reports that an object with the name exists, and that another object controls it.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: ErrMaintenanceCRTargetMismatch
var ErrOwnerMismatch = errors.New("another object controls the existing object")

// ErrUnverified reports that ApplyControlled cannot read the object with the name to check what controls it.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: ErrMaintenanceCRUnverified
var ErrUnverified = errors.New("the existing object could not be verified")

// ErrOtherOwner reports that another object of the kind of the owner, with another name, controls the object.
var ErrOtherOwner = errors.New("another object of the kind of the owner controls the existing object")

// createAttempts is the number of creates of ApplyControlled: the object can go between a create and a read.
const createAttempts = 2

// IsCollision reports whether err says that another object holds, or can hold, the name, so the call created nothing.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: IsMaintenanceCRCollision
func IsCollision(err error) bool {
	return errors.Is(err, ErrOwnerMismatch) || errors.Is(err, ErrUnverified)
}

// Object is a client.Object that copies itself into another object of its type, as the generated DeepCopyInto does.
type Object[T any] interface {
	client.Object
	// DeepCopyInto copies the object into another object of its type.
	DeepCopyInto(T)
}

// ApplyControlled creates obj as fieldOwner, or adopts the object of owner with its name, and reports a create.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient.createOrReuseMaintenanceCR
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: checkExistingMaintenanceCR
func ApplyControlled[T Object[T]](ctx context.Context, c client.Client, live client.Reader, owner client.Object,
	obj T, fieldOwner string) (bool, error) {
	kind := kindOf(obj)

	for range createAttempts {
		existing := newObject(obj)

		err := live.Get(ctx, client.ObjectKeyFromObject(obj), existing)
		if err == nil {
			if !metav1.IsControlledBy(existing, owner) {
				return false, OwnerError(existing, owner)
			}

			existing.DeepCopyInto(obj)

			return false, nil
		}

		if !apierrors.IsNotFound(err) {
			return false, fmt.Errorf("%w: reading %s %s: %w", ErrUnverified, kind, obj.GetName(), err)
		}

		created, err := create(ctx, c, obj, fieldOwner)
		if !apierrors.IsAlreadyExists(err) {
			return created, err
		}

		klog.FromContext(ctx).V(4).Info("The object exists, but the read did not find it", "kind", kind, "name",
			obj.GetName())
	}

	return false, fmt.Errorf("%w: %s %s exists at each create, and is gone at each read", ErrUnverified, kind,
		obj.GetName())
}

// OwnerError returns the error for obj, which owner does not control: also ErrOtherOwner for an owner of its kind.
func OwnerError(obj, owner client.Object) error {
	ownerKind := kindOf(owner)

	controller := metav1.GetControllerOf(obj)
	if controller != nil && controller.Kind == ownerKind && controller.Name != owner.GetName() {
		return fmt.Errorf("%w: %w: %s %s is controlled by %s %s", ErrOwnerMismatch, ErrOtherOwner, kindOf(obj),
			obj.GetName(), ownerKind, controller.Name)
	}

	return fmt.Errorf("%w: %s %s is not controlled by %s %s", ErrOwnerMismatch, kindOf(obj), obj.GetName(),
		ownerKind, owner.GetName())
}

// create creates obj as fieldOwner, with the trace context of the pass, and reads the created object into obj.
func create(ctx context.Context, c client.Client, obj client.Object, fieldOwner string) (bool, error) {
	kind := kindOf(obj)

	span := trace.SpanFromContext(ctx)
	if span.SpanContext().IsValid() {
		tracing.SetAnnotation(ctx, obj)
	}

	content, err := applyConfiguration(c, obj)
	if err != nil {
		return false, err
	}

	if err := c.Create(ctx, content, client.FieldOwner(fieldOwner)); err != nil {
		return false, fmt.Errorf("failed to create %s %s: %w", kind, obj.GetName(), err)
	}

	klog.FromContext(ctx).V(4).Info("Created the object", "kind", kind, "name", obj.GetName())
	span.AddEvent("object.created", trace.WithAttributes(attribute.String("k8s.object.kind", kind),
		attribute.String("k8s.object.name", obj.GetName())))

	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(content.Object, obj); err != nil {
		return true, fmt.Errorf("failed to read the %s %s that the create made: %w", kind, obj.GetName(), err)
	}

	return true, nil
}

// applyConfiguration returns obj as the unstructured object of a create, with no creation time and no status.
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

// GetCachedOrLive reads the object of key into obj from cache, else from live, and reports whether the object exists.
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

// kindOf returns the kind of obj for the messages: the kind that obj carries, else the name of its Go type.
func kindOf(obj client.Object) string {
	if kind := obj.GetObjectKind().GroupVersionKind().Kind; kind != "" {
		return kind
	}

	return reflect.TypeOf(obj).Elem().Name()
}
