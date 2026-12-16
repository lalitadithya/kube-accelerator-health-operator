package kubeclient

// This file reads, creates and deletes the objects that an object of the pipeline controls: the RemediationRequests
// and the ValidationRequests of an Incident, and the test resources of a ValidationRequest. It is the maintenance CR
// code of the fault-remediation of NVSentinel (createOrReuseMaintenanceCR and checkExistingMaintenanceCR), for every
// kind of object.

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// ErrOwnerMismatch reports that an object with the name exists, and that another object, or nobody, controls it: for
// example the request of an earlier Incident of the node, which the garbage collector has not deleted yet. Callers
// keep that object and wait.
var ErrOwnerMismatch = errors.New("another object controls the existing object")

// ErrUnverified reports that an object with the name exists, or existed, but could not be read to check what controls
// it. Callers handle it like ErrOwnerMismatch.
var ErrUnverified = errors.New("the existing object could not be verified")

// IsCollision reports whether another object holds, or may hold, the name. Nothing was created and nothing failed, so
// the caller waits and tries again.
func IsCollision(err error) bool {
	return errors.Is(err, ErrOwnerMismatch) || errors.Is(err, ErrUnverified)
}

// maxCreates bounds the create calls of one CreateOrAdopt. The object that holds the name can be deleted between the
// create that reports AlreadyExists and the read that verifies it, so the create runs once more.
const maxCreates = 2

// Object is an object that copies itself into another object of its type, as the generated DeepCopyInto does.
type Object[T any] interface {
	client.Object
	DeepCopyInto(T)
}

// CreateOrAdopt creates obj with c, the client of the manager. An existing object with the name of obj that owner
// controls counts as created, and is copied into obj, as an existing maintenance CR does in fault-remediation: a pass
// after a crash finds it. It reports whether it created obj. It reads an existing object from live, the API server,
// because the cache can lag. An existing object that another object controls gives ErrOwnerMismatch, and one that it
// cannot read gives ErrUnverified.
func CreateOrAdopt[T Object[T]](ctx context.Context, c client.Client, live client.Reader, owner client.Object,
	obj T) (bool, error) {
	kind := kindOf(obj)

	for range maxCreates {
		err := c.Create(ctx, obj)
		if err == nil {
			return true, nil
		}

		if !apierrors.IsAlreadyExists(err) {
			return false, fmt.Errorf("failed to create %s %s: %w", kind, obj.GetName(), err)
		}

		existing := newObject(obj)

		err = live.Get(ctx, client.ObjectKeyFromObject(obj), existing)
		if apierrors.IsNotFound(err) {
			klog.FromContext(ctx).V(2).Info("The existing object was deleted after the create found it, creating it "+
				"again", "kind", kind, "name", obj.GetName())

			continue
		}

		if err != nil {
			return false, fmt.Errorf("%w: reading %s %s: %w", ErrUnverified, kind, obj.GetName(), err)
		}

		if !metav1.IsControlledBy(existing, owner) {
			return false, fmt.Errorf("%w: %s %s is not controlled by %s %s", ErrOwnerMismatch, kind, obj.GetName(),
				kindOf(owner), owner.GetName())
		}

		existing.DeepCopyInto(obj)

		return false, nil
	}

	return false, fmt.Errorf("%w: %s %s was deleted again before it could be read", ErrUnverified, kind,
		obj.GetName())
}

// GetCachedOrLive reads the object named by key into obj from cache, and from live, the API server, when the cache does
// not have it: the cache can lag an object that the last pass created, or a node that just joined the cluster. It
// reports whether the object exists.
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

// DeleteControlled deletes the object with the name of obj when owner controls it, as the garbage collector deletes
// the requests of a deleted Node in NVSentinel. It reads the object into obj with GetCachedOrLive. deleted reports
// whether the call deleted the object, and gone whether no object that owner controls has the name after the call. An
// object that another object controls is left as it is.
func DeleteControlled(ctx context.Context, c client.Client, live client.Reader, owner client.Object,
	obj client.Object) (deleted, gone bool, err error) {
	found, err := GetCachedOrLive(ctx, c, live, client.ObjectKeyFromObject(obj), obj)
	if err != nil {
		return false, false, err
	}

	if !found || obj.GetDeletionTimestamp() != nil {
		return false, true, nil
	}

	if !metav1.IsControlledBy(obj, owner) {
		return false, false, nil
	}

	uid := obj.GetUID()

	err = c.Delete(ctx, obj, client.Preconditions{UID: &uid})
	if apierrors.IsNotFound(err) {
		return false, true, nil
	}

	if err != nil {
		return false, false, fmt.Errorf("failed to delete %s %s: %w", kindOf(obj), obj.GetName(), err)
	}

	return true, true, nil
}

// newObject returns an empty object of the type and the kind of like, to read an object into.
func newObject[T client.Object](like T) T {
	fresh := reflect.New(reflect.TypeOf(like).Elem()).Interface().(T)
	fresh.GetObjectKind().SetGroupVersionKind(like.GetObjectKind().GroupVersionKind())

	return fresh
}

// kindOf names the kind of obj in the messages: the kind that it carries, such as the kind of an unstructured object,
// or the name of its Go type.
func kindOf(obj client.Object) string {
	if kind := obj.GetObjectKind().GroupVersionKind().Kind; kind != "" {
		return kind
	}

	return reflect.TypeOf(obj).Elem().Name()
}
