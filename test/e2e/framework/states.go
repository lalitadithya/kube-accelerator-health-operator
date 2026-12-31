package framework

import (
	"context"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/watch"
	toolscache "k8s.io/client-go/tools/cache"
	watchtools "k8s.io/client-go/tools/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// RecordStates starts a [StateRecorder] for the Incident of the node, and stops it after the spec.
// NVSentinel: tests/helpers/kube.go: StartNodeLabelWatcher
func (f *Framework) RecordStates(ctx context.Context, nodeName string) *StateRecorder {
	ginkgo.GinkgoHelper()

	watcher, err := client.NewWithWatch(f.Config, client.Options{Scheme: f.Client.Scheme()})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	recorder := &StateRecorder{}

	incidents := &incidentv1alpha1.IncidentList{}
	incidentEvents := watchNamed(ctx, watcher, incidents, nodeName)

	for _, incident := range incidents.Items {
		recorder.add(&incident)
	}

	go recorder.recordIncidents(incidentEvents)

	return recorder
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
