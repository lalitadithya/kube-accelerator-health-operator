package stage

import (
	"context"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// changesKey is the key of the condition changes of a reconcile in the context of the reconcile.
type changesKey struct{}

// Change is a new status or reason of a condition that a reconcile writes on an object.
type Change struct {
	// Object is the object that the reconcile read, before the write.
	Object client.Object
	// Condition is the written condition.
	Condition metav1.Condition
}

// The labels of the metrics.
const (
	// labelCondition is the label of the type of a condition.
	labelCondition = "condition"
	// labelStatus is the label of the status of a condition.
	labelStatus = "status"
)

// tracerName is the name of the tracer of the reconciles.
const tracerName = "github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"

// ParentFunc returns the reconciled object of req, and the object whose annotation holds its trace context; or nils.
type ParentFunc func(ctx context.Context, req reconcile.Request) (obj, carrier client.Object)
