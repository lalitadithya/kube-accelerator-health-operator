package kubeclient

import (
	"context"
	"fmt"
	"reflect"

	"go.opentelemetry.io/otel/attribute"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"

	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// ErrOwnerMismatch reports that an object with the name exists, and that another object controls it.
var ErrOwnerMismatch = fmt.Errorf("another object controls the existing object: %w", sharederrors.ErrConflict)

// ErrUnverified reports that ApplyControlled cannot read the object with the name to check what controls it.
var ErrUnverified = fmt.Errorf("the existing object could not be verified: %w", sharederrors.ErrUnavailable)

// TypedReference returns the reference to obj: the group and the kind of its type in scheme, and its name.
func TypedReference(obj client.Object, scheme *runtime.Scheme) (corev1.TypedObjectReference, error) {
	gvk, err := apiutil.GVKForObject(obj, scheme)
	if err != nil {
		return corev1.TypedObjectReference{}, fmt.Errorf("failed to find the kind of %s: %w", obj.GetName(), err)
	}

	return corev1.TypedObjectReference{APIGroup: &gvk.Group, Kind: gvk.Kind, Name: obj.GetName()}, nil
}

// ApplyControlled creates obj as fieldOwner with opts, or adopts the object of owner by its name, and reports a create.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient.createMaintenanceCR
func ApplyControlled[T Object[T]](
	ctx context.Context,
	kubeClient client.Client,
	live client.Reader,
	owner client.Object,
	obj T,
	fieldOwner string,
	opts ...client.CreateOption,
) (bool, error) {
	logger := klog.FromContext(ctx)
	kind := kindOf(obj)

	for range createAttempts {
		existing := newObject(obj)

		err := live.Get(ctx, client.ObjectKeyFromObject(obj), existing)
		if err != nil {
			if !apierrors.IsNotFound(err) {
				return false, fmt.Errorf("%w: failed to read %s %s: %w", ErrUnverified, kind, obj.GetName(), err)
			}

			created, err := create(ctx, kubeClient, obj, fieldOwner, opts)
			if err != nil {
				if !apierrors.IsAlreadyExists(err) {
					return created, fmt.Errorf("failed to apply %s %s: %w", kind, obj.GetName(), err)
				}

				logger.V(4).Info("The object exists, but the read did not find it", "kind", kind, "name", obj.GetName())

				continue
			}

			return created, nil
		}

		if !metav1.IsControlledBy(existing, owner) {
			return false, OwnerError(existing, owner)
		}

		existing.DeepCopyInto(obj)

		return false, nil
	}

	return false, fmt.Errorf(
		"%w: %s %s exists at each create, and is gone at each read",
		ErrUnverified,
		kind,
		obj.GetName(),
	)
}

// OwnerError returns the error for obj, which owner does not control: also ErrOtherOwner for an owner of its kind.
func OwnerError(obj, owner client.Object) error {
	ownerKind := kindOf(owner)

	controller := metav1.GetControllerOf(obj)

	otherOwnerOfKind := controller != nil && controller.Kind == ownerKind && controller.Name != owner.GetName()
	if otherOwnerOfKind {
		return fmt.Errorf(
			"%w: %w: %s %s is controlled by %s %s",
			ErrOwnerMismatch,
			sharederrors.ErrOtherOwner,
			kindOf(obj),
			obj.GetName(),
			ownerKind,
			controller.Name,
		)
	}

	return fmt.Errorf(
		"%w: %s %s is not controlled by %s %s",
		ErrOwnerMismatch,
		kindOf(obj),
		obj.GetName(),
		ownerKind,
		owner.GetName(),
	)
}

// create creates obj as fieldOwner with opts in its span, with no creation time, no status and the trace context.
func create(
	ctx context.Context,
	kubeClient client.Client,
	obj client.Object,
	fieldOwner string,
	opts []client.CreateOption,
) (_ bool, err error) {
	kind := kindOf(obj)

	ctx, span := tracing.Start(
		ctx,
		"kubeclient.create",
		attribute.String("k8s.object.kind", kind),
		attribute.String("k8s.object.name", obj.GetName()),
	)
	defer tracing.End(span, &err)

	if span.SpanContext().IsValid() {
		tracing.SetAnnotation(ctx, obj)
	}

	gvk, err := apiutil.GVKForObject(obj, kubeClient.Scheme())
	if err != nil {
		return false, fmt.Errorf("failed to find the kind of the object: %w", err)
	}

	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		return false, fmt.Errorf("failed to convert the object: %w", err)
	}

	apply := &unstructured.Unstructured{Object: content}
	apply.SetGroupVersionKind(gvk)
	unstructured.RemoveNestedField(apply.Object, "metadata", "creationTimestamp")
	unstructured.RemoveNestedField(apply.Object, "status")

	createOptions := append([]client.CreateOption{client.FieldOwner(fieldOwner)}, opts...)
	if err := kubeClient.Create(ctx, apply, createOptions...); err != nil {
		return false, fmt.Errorf("failed to create the object: %w", err)
	}

	logger := klog.FromContext(ctx)
	logger.V(4).Info("Created the object", "kind", kind, "name", obj.GetName())

	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(apply.Object, obj); err != nil {
		return true, fmt.Errorf("failed to read the created object: %w", err)
	}

	return true, nil
}

// GetCachedOrLive reads the object of key into obj from cache, else from live, and reports whether the object exists.
func GetCachedOrLive(
	ctx context.Context,
	cache client.Reader,
	live client.Reader,
	key client.ObjectKey,
	obj client.Object,
) (bool, error) {
	err := cache.Get(ctx, key, obj)
	if err != nil {
		if apierrors.IsNotFound(err) {
			err = live.Get(ctx, key, obj)
		}
	}

	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}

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

	goType := reflect.TypeOf(obj).Elem()

	return goType.Name()
}
