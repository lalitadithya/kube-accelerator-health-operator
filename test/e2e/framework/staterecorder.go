package framework

import (
	"context"
	"slices"
	"sync"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/watch"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// StateRecorder records each state of the pipeline of the Incident of a node, and the versions of the Incident.
// NVSentinel: tests/helpers/kube.go: labelWatcherState
type StateRecorder struct {
	// mu guards the fields that the watch writes.
	mu sync.Mutex
	// states are the states of the Incident in order, also of a later Incident of the node, with "" for none.
	states []string
	// last is the last version of the Incident that the watch delivered.
	last *incidentv1alpha1.Incident
	// deleted is the last version of each deleted Incident, in order.
	deleted []*incidentv1alpha1.Incident
	// waited is the number of the versions of deleted that WaitForDeletion returned.
	waited int
}

// recordIncidents keeps the versions and the states of the Incident from the events of its watch.
func (r *StateRecorder) recordIncidents(events watch.Interface) {
	defer ginkgo.GinkgoRecover()

	for event := range events.ResultChan() {
		incident, ok := event.Object.(*incidentv1alpha1.Incident)

		switch {
		case !ok:
		case event.Type == watch.Added || event.Type == watch.Modified:
			r.add(incident)
		case event.Type == watch.Deleted:
			r.markDeleted(incident)
		}
	}
}

// States returns the recorded states in order, with "" for each Incident version with no state, and for a delete.
func (r *StateRecorder) States() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return slices.Clone(r.states)
}

// Last returns the last version of the Incident that the watch delivered, or nil before the first version.
func (r *StateRecorder) Last() *incidentv1alpha1.Incident {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.last.DeepCopy()
}

// WaitForDeletion waits for the next deletion of the Incident, and returns its last version with each condition.
func (r *StateRecorder) WaitForDeletion(ctx context.Context) *incidentv1alpha1.Incident {
	ginkgo.GinkgoHelper()

	var deleted *incidentv1alpha1.Incident

	gomega.Eventually(ctx, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()

		if r.waited == len(r.deleted) {
			return false
		}

		deleted = r.deleted[r.waited]
		r.waited++

		return true
	}).
		WithTimeout(Timeout).
		WithPolling(Interval).
		Should(gomega.BeTrue(), "the Incident is not deleted")

	return deleted.DeepCopy()
}

// addState records state, or the error of a condition with no state, when it is not the last recorded state.
func (r *StateRecorder) addState(state incidentv1alpha1.NodeState, err error) {
	value := string(state)
	if err != nil {
		value = err.Error()
	}

	last := ""
	if len(r.states) > 0 {
		last = r.states[len(r.states)-1]
	}

	if value != last {
		r.states = append(r.states, value)
	}
}

// add keeps the Incident as the last version, and records its state.
func (r *StateRecorder) add(incident *incidentv1alpha1.Incident) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.last = incident.DeepCopy()
	r.addState(incidentv1alpha1.NodeStateOf(incident))
}

// markDeleted records the last version of a deleted Incident, and no state.
func (r *StateRecorder) markDeleted(incident *incidentv1alpha1.Incident) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.last = incident.DeepCopy()
	r.deleted = append(r.deleted, incident.DeepCopy())
	r.addState("", nil)
}
