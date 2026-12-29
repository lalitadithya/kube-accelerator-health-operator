package stage

import (
	"context"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// changesKey is the key of the condition changes of a pass in the context of the pass.
type changesKey struct{}

// Change is a new status or reason of a condition that a pass writes on an Incident.
type Change struct {
	// Incident is the Incident that the pass read, before the write.
	Incident *incidentv1alpha1.Incident
	// Condition is the written condition.
	Condition metav1.Condition
}

// Changes are the condition changes that one pass writes, in the order of the writes.
type Changes struct {
	// list holds the changes.
	list []Change
}

// WithChanges returns ctx with an empty list of the condition changes of a pass, which Record fills, and the list.
func WithChanges(ctx context.Context) (context.Context, *Changes) {
	changes := &Changes{}

	return context.WithValue(ctx, changesKey{}, changes), changes
}

// List returns the changes, in the order of the writes.
func (c *Changes) List() []Change {
	return c.list
}

// addChange adds the written condition to the changes of ctx, when it has a new status or reason against before.
func addChange(ctx context.Context, before *incidentv1alpha1.Incident, condition metav1.Condition) {
	changes, ok := ctx.Value(changesKey{}).(*Changes)

	newState := ok && stateChanged(before, condition)
	if !newState {
		return
	}

	changes.list = append(changes.list, Change{
		Incident:  before,
		Condition: condition,
	})
}

// stateChanged reports whether condition has a status or a reason other than the condition of its type in before.
func stateChanged(before *incidentv1alpha1.Incident, condition metav1.Condition) bool {
	if condition.Type == "" {
		return false
	}

	current := meta.FindStatusCondition(before.Status.Conditions, condition.Type)

	return current == nil || current.Status != condition.Status || current.Reason != condition.Reason
}
