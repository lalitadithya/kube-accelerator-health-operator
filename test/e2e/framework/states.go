package framework

import (
	"context"
	"slices"
	"sync"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/watch"
	toolscache "k8s.io/client-go/tools/cache"
	watchtools "k8s.io/client-go/tools/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// StateRecorder records each value of the state label of a node, and the versions of the Incident of the node.
// NVSentinel: tests/helpers/kube.go: labelWatcherState
type StateRecorder struct {
	// mu guards the fields that the watches write.
	mu sync.Mutex
	// states are the values of the state label in order, also for a later Incident of the node, with "" for a removal.
	states []string
	// last is the last version of the Incident that the watch delivered.
	last *incidentv1alpha1.Incident
	// deleted is the last version of each deleted Incident, in order.
	deleted []*incidentv1alpha1.Incident
	// waited is the number of the versions of deleted that WaitForDeletion returned.
	waited int
}

// RecordStates starts a [StateRecorder] for the node and its Incident, and stops it after the spec.
// NVSentinel: tests/helpers/kube.go: StartNodeLabelWatcher
func (f *Framework) RecordStates(ctx context.Context, nodeName string) *StateRecorder {
	ginkgo.GinkgoHelper()

	watcher, err := client.NewWithWatch(f.Config, client.Options{Scheme: f.Client.Scheme()})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	recorder := &StateRecorder{}

	nodes := &corev1.NodeList{}
	nodeEvents := watchNamed(ctx, watcher, nodes, nodeName)

	for _, node := range nodes.Items {
		recorder.addState(&node)
	}

	incidents := &incidentv1alpha1.IncidentList{}
	incidentEvents := watchNamed(ctx, watcher, incidents, nodeName)

	for _, incident := range incidents.Items {
		recorder.add(&incident)
	}

	go recorder.recordStates(nodeEvents)
	go recorder.recordIncidents(incidentEvents)

	return recorder
}

// recordStates records the values of the state label from the events of the watch of the node.
func (r *StateRecorder) recordStates(events watch.Interface) {
	defer ginkgo.GinkgoRecover()

	for event := range events.ResultChan() {
		node, isNode := event.Object.(*corev1.Node)
		isChange := event.Type == watch.Added || event.Type == watch.Modified

		if isNode && isChange {
			r.addState(node)
		}
	}
}

// recordIncidents keeps the versions of the Incident from the events of its watch.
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

// watchNamed lists into list the objects with the name, and returns a watch of their changes after the list.
func watchNamed(
	ctx context.Context,
	watchClient client.WithWatch,
	list client.ObjectList,
	name string,
) watch.Interface {
	ginkgo.GinkgoHelper()

	selector := fields.OneTermEqualSelector("metadata.name", name)
	gomega.Expect(watchClient.List(ctx, list, client.MatchingFieldsSelector{Selector: selector})).To(gomega.Succeed())

	listWatch := &toolscache.ListWatch{
		WatchFuncWithContext: func(ctx context.Context, options metav1.ListOptions) (watch.Interface, error) {
			options.FieldSelector = selector.String()

			return watchClient.Watch(ctx, list, &client.ListOptions{Raw: &options})
		},
	}

	watchCtx, stop := context.WithCancel(context.Background())
	ginkgo.DeferCleanup(stop)

	retryWatcher, err := watchtools.NewRetryWatcherWithContext(watchCtx, list.GetResourceVersion(), listWatch)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	return retryWatcher
}

// States returns the recorded values of the state label in order, with "" for each removal of the label.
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

// addState records the value of the state label of node, or "" with no label, when it is not the last recorded value.
func (r *StateRecorder) addState(node *corev1.Node) {
	value := node.Labels[incidentv1alpha1.NodeStateLabel]

	r.mu.Lock()
	defer r.mu.Unlock()

	last := ""
	if len(r.states) > 0 {
		last = r.states[len(r.states)-1]
	}

	if value != last {
		r.states = append(r.states, value)
	}
}

// add keeps the Incident as the last version.
func (r *StateRecorder) add(incident *incidentv1alpha1.Incident) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.last = incident.DeepCopy()
}

// markDeleted records the last version of a deleted Incident.
func (r *StateRecorder) markDeleted(incident *incidentv1alpha1.Incident) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.last = incident.DeepCopy()
	r.deleted = append(r.deleted, incident.DeepCopy())
}
