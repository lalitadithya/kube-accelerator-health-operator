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

// StateRecorder records each change of the [PipelineState] of the Incident of a node, from a watch. It only records
// the states: [InOrder] checks their order.
// NVSentinel: tests/helpers/kube.go: labelWatcherState
type StateRecorder struct {
	mu     sync.Mutex
	states []string
	stop   context.CancelFunc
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
			if ok && (event.Type == watch.Added || event.Type == watch.Modified) {
				r.add(incident)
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

// add records the state of the Incident when it is not the last recorded state.
func (r *StateRecorder) add(incident *v1alpha1.Incident) {
	state := PipelineState(incident)

	r.mu.Lock()
	defer r.mu.Unlock()

	if state != "" && (len(r.states) == 0 || r.states[len(r.states)-1] != state) {
		r.states = append(r.states, state)
	}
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
