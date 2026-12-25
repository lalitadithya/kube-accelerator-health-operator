package cache

import (
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
)

// NotInInitialList passes each event but a create of the first list of the informer.
func NotInInitialList() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(create event.CreateEvent) bool {
			return !create.IsInInitialList
		},
	}
}

// KeptFieldsChanged passes the creates, the deletes, and the updates of a field that the cache keeps, beyond the RV.
func KeptFieldsChanged() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(update event.UpdateEvent) bool {
			return keptFieldsChanged(update.ObjectOld, update.ObjectNew)
		},
	}
}

// keptFieldsChanged reports whether two cached objects differ in a field other than the resourceVersion.
func keptFieldsChanged(oldObject, newObject client.Object) bool {
	switch oldTyped := oldObject.(type) {
	case *corev1.Node:
		return changedBeyondVersion(oldTyped, newObject)
	case *corev1.Pod:
		return changedBeyondVersion(oldTyped, newObject)
	}

	if oldObject == nil || newObject == nil {
		return true
	}

	oldCopy, oldIsObject := oldObject.DeepCopyObject().(client.Object)
	newCopy, newIsObject := newObject.DeepCopyObject().(client.Object)

	if !oldIsObject || !newIsObject {
		return true
	}

	oldCopy.SetResourceVersion("")
	newCopy.SetResourceVersion("")

	return !apiequality.Semantic.DeepEqual(oldCopy, newCopy)
}

// changedBeyondVersion reports whether newObject differs from oldObject beyond the RV, with copies of the top level.
func changedBeyondVersion[T any, PT interface {
	*T
	client.Object
}](oldObject PT, newObject client.Object) bool {
	newTyped, isSameKind := newObject.(PT)
	if oldObject == nil || !isSameKind || newTyped == nil {
		return true
	}

	oldCopy, newCopy := *oldObject, *newTyped
	PT(&oldCopy).SetResourceVersion("")
	PT(&newCopy).SetResourceVersion("")

	return !apiequality.Semantic.DeepEqual(oldCopy, newCopy)
}
