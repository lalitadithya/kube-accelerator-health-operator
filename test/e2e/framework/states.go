package framework

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/tools/cache"
	watchtools "k8s.io/client-go/tools/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// The states of the pipeline that a [StateRecorder] records, as the values of the state label of NVSentinel.
// NVSentinel: commons/pkg/statemanager/statemanager.go: QuarantinedLabelValue
const (
	// StateQuarantined is the state after the quarantine.
	StateQuarantined = "quarantined"
	// StateDraining is the state during the drain.
	StateDraining = "draining"
	// StateDrainSucceeded is the state after the drain.
	StateDrainSucceeded = "drain-succeeded"
	// StateRemediating is the state during the remediation.
	StateRemediating = "remediating"
	// StateRemediationSucceeded is the state after a remediation that succeeded.
	StateRemediationSucceeded = "remediation-succeeded"
	// StateRemediationFailed is the state after a remediation that failed.
	StateRemediationFailed = "remediation-failed"
	// StateReleased is the state after the release of the quarantine, when NVSentinel removes the state label.
	StateReleased = "released"
)

// PipelineState returns the state of the pipeline that the conditions of the Incident record, or "" before it.
func PipelineState(incident *v1alpha1.Incident) string {
	conditions := incident.Status.Conditions
	reason := func(conditionType string) string { return v1alpha1.ConditionReason(conditions, conditionType) }

	switch {
	case reason(v1alpha1.ConditionQuarantined) == v1alpha1.ReasonUnquarantined:
		return StateReleased
	case meta.IsStatusConditionTrue(conditions, v1alpha1.ConditionRemediated):
		return StateRemediationSucceeded
	case reason(v1alpha1.ConditionRemediated) == v1alpha1.ReasonFailed:
		return StateRemediationFailed
	case reason(v1alpha1.ConditionRemediated) == v1alpha1.ReasonInProgress:
		return StateRemediating
	case meta.IsStatusConditionTrue(conditions, v1alpha1.ConditionDrained):
		return StateDrainSucceeded
	case reason(v1alpha1.ConditionDrained) == v1alpha1.ReasonInProgress:
		return StateDraining
	case meta.IsStatusConditionTrue(conditions, v1alpha1.ConditionQuarantined):
		return StateQuarantined
	default:
		return ""
	}
}

// StateRecorder records each change of the [PipelineState] of the Incident of a node, from a watch.
// NVSentinel: tests/helpers/kube.go: labelWatcherState
type StateRecorder struct {
	// mu guards the fields that the watch writes.
	mu sync.Mutex
	// states are the recorded states, in order, also of a later Incident of the node.
	states []string
	// last is the last version of the Incident that the watch delivered.
	last *v1alpha1.Incident
	// deleted is the last version of each deleted Incident, in order.
	deleted []*v1alpha1.Incident
	// waited is the number of the versions of deleted that WaitForDeletion returned.
	waited int
	// stop stops the watch.
	stop context.CancelFunc
}

// RecordStates starts a [StateRecorder] for the Incident of the node, and stops it after the spec.
// NVSentinel: tests/helpers/kube.go: StartNodeLabelWatcher
func (f *Framework) RecordStates(ctx context.Context, node string) *StateRecorder {
	ginkgo.GinkgoHelper()

	watcher, err := client.NewWithWatch(f.Config, client.Options{Scheme: f.Client.Scheme()})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	selector := fields.OneTermEqualSelector("metadata.name", node)

	list := &v1alpha1.IncidentList{}
	gomega.Expect(watcher.List(ctx, list, client.MatchingFieldsSelector{Selector: selector})).To(gomega.Succeed())

	lw := &cache.ListWatch{
		WatchFuncWithContext: func(ctx context.Context, options metav1.ListOptions) (watch.Interface, error) {
			options.FieldSelector = selector.String()

			return watcher.Watch(ctx, &v1alpha1.IncidentList{}, &client.ListOptions{Raw: &options})
		},
	}

	watchCtx, stop := context.WithCancel(context.Background())
	ginkgo.DeferCleanup(stop)

	w, err := watchtools.NewRetryWatcherWithContext(watchCtx, list.ResourceVersion, lw)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	r := &StateRecorder{stop: stop}

	for i := range list.Items {
		r.add(&list.Items[i])
	}

	go func() {
		defer ginkgo.GinkgoRecover()

		for event := range w.ResultChan() {
			incident, ok := event.Object.(*v1alpha1.Incident)

			switch {
			case !ok:
			case event.Type == watch.Added || event.Type == watch.Modified:
				r.add(incident)
			case event.Type == watch.Deleted:
				r.markDeleted(incident)
			}
		}
	}()

	return r
}

// States returns the recorded states, in order.
func (r *StateRecorder) States() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return slices.Clone(r.states)
}

// Stop stops the watch.
func (r *StateRecorder) Stop() {
	r.stop()
}

// Last returns the last version of the Incident that the watch delivered, or nil before the first version.
func (r *StateRecorder) Last() *v1alpha1.Incident {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.last.DeepCopy()
}

// WaitForDeletion waits for the next deletion of the Incident, and returns its last version with each condition.
func (r *StateRecorder) WaitForDeletion(ctx context.Context) *v1alpha1.Incident {
	ginkgo.GinkgoHelper()

	var deleted *v1alpha1.Incident

	gomega.Eventually(ctx, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()

		if r.waited == len(r.deleted) {
			return false
		}

		deleted = r.deleted[r.waited]
		r.waited++

		return true
	}).WithTimeout(Timeout).WithPolling(Interval).Should(gomega.BeTrue(), "the Incident is not deleted")

	return deleted.DeepCopy()
}

// add keeps the Incident as the last version, and records its state when it is not the last recorded state.
func (r *StateRecorder) add(incident *v1alpha1.Incident) {
	state := PipelineState(incident)

	r.mu.Lock()
	defer r.mu.Unlock()

	r.last = incident.DeepCopy()

	if state != "" && (len(r.states) == 0 || r.states[len(r.states)-1] != state) {
		r.states = append(r.states, state)
	}
}

// markDeleted records the last version of a deleted Incident.
func (r *StateRecorder) markDeleted(incident *v1alpha1.Incident) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.last = incident.DeepCopy()
	r.deleted = append(r.deleted, incident.DeepCopy())
}

// InOrder returns an error when the expected states are not in the observed states in the same order.
func InOrder(observed []string, expected ...string) error {
	next := 0

	for _, state := range observed {
		if next < len(expected) && state == expected[next] {
			next++
		}
	}

	if next < len(expected) {
		return fmt.Errorf("the states %s are not in order in the observed states %s",
			strings.Join(expected[next:], ", "), strings.Join(observed, ", "))
	}

	return nil
}
