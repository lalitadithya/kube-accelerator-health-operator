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

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// The states of the pipeline that a [StateRecorder] records. The first six are the values of the state label
// dgxc.nvidia.com/nvsentinel-state. StateReleased is the removal of the label at the end of the quarantine.
// NVSentinel: commons/pkg/statemanager/statemanager.go: QuarantinedLabelValue
const (
	StateQuarantined          = "quarantined"
	StateDraining             = "draining"
	StateDrainSucceeded       = "drain-succeeded"
	StateRemediating          = "remediating"
	StateRemediationSucceeded = "remediation-succeeded"
	StateRemediationFailed    = "remediation-failed"
	StateReleased             = "released"
)

// PipelineState returns the state of the pipeline that the conditions of the Incident record: the latest stage, as
// the state label of NVSentinel. It returns "" before the quarantine.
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
	case reason(v1alpha1.ConditionRemediated) == v1alpha1.ReasonPending,
		reason(v1alpha1.ConditionRemediated) == v1alpha1.ReasonInProgress:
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

// StateRecorder records each change of the [PipelineState] of the Incident of a node, from a watch: [InOrder] checks
// their order. It also keeps the last version of the Incident, and the last version of each deleted Incident. The TTL
// controller of the router deletes the Incident after the release of the node, so a check after the release reads the
// last version. A new Incident of the node after a deletion adds its states to the same record.
// NVSentinel: tests/helpers/kube.go: labelWatcherState
type StateRecorder struct {
	mu     sync.Mutex
	states []string
	// last is the last version of the Incident that the watch delivered.
	last *v1alpha1.Incident
	// deleted is the last version of each deleted Incident, in order, and waited is the number of these versions that
	// WaitForDeletion returned.
	deleted []*v1alpha1.Incident
	waited  int
	stop    context.CancelFunc
}

// RecordStates starts a [StateRecorder] for the Incident of the node. DeferCleanup stops it after the spec, or after
// the container of an Ordered container.
// NVSentinel: tests/helpers/kube.go: StartNodeLabelWatcher
func (f *Framework) RecordStates(ctx context.Context, node string) *StateRecorder {
	ginkgo.GinkgoHelper()

	watcher, err := client.NewWithWatch(f.Config, client.Options{Scheme: f.Client.Scheme()})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	selector := fields.OneTermEqualSelector("metadata.name", node)

	list := &v1alpha1.IncidentList{}
	gomega.Expect(watcher.List(ctx, list, client.MatchingFieldsSelector{Selector: selector})).To(gomega.Succeed())

	// The retry watcher starts the watch again after an error, from the last event. Thus it gets each event.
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

// WaitForDeletion waits for the next deletion of the Incident that the watch delivers, and returns the last version of
// the Incident. That version has each condition that a stage recorded. Each call returns the next deletion, so a spec
// with a second Incident of the node gets the deletion of each Incident in order.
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

// add records the state of the Incident when it is not the last recorded state, and keeps the Incident as the last
// version.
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

// InOrder returns an error when the expected states are not in the observed states in the same order. Other states
// can come between them, as the label watcher of NVSentinel lets a fast change skip a label.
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
