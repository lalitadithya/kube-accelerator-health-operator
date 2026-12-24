package cache

import (
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
)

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
