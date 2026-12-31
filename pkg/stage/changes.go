package stage

import (
	"context"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Changes are the condition changes that one reconcile writes, in the order of the writes.
type Changes struct {
	// list holds the changes.
	list []Change
}

// WithChanges returns ctx with an empty list of the condition changes of a reconcile, which AddChange fills.
func WithChanges(ctx context.Context) (context.Context, *Changes) {
	changes := &Changes{}

	return context.WithValue(ctx, changesKey{}, changes), changes
}

// List returns the changes, in the order of the writes.
func (c *Changes) List() []Change {
	return c.list
}

// AddChange adds condition, a write on object, to the changes of ctx when conditions had another status or reason.
func AddChange(ctx context.Context, object client.Object, conditions []metav1.Condition, condition metav1.Condition) {
	changes, ok := ctx.Value(changesKey{}).(*Changes)

	newState := ok && stateChanged(conditions, condition)
	if !newState {
		return
	}

	changes.list = append(changes.list, Change{
		Object:    object,
		Condition: condition,
	})
}

// stateChanged reports whether condition has a status or a reason other than the condition of its type in conditions.
func stateChanged(conditions []metav1.Condition, condition metav1.Condition) bool {
	if condition.Type == "" {
		return false
	}

	current := meta.FindStatusCondition(conditions, condition.Type)

	return current == nil || current.Status != condition.Status || current.Reason != condition.Reason
}
