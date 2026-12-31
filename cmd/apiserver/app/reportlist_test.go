package app_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/google/uuid"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/registry/incidentreport"
)

// errFirstWatch ends the first watch of the informer of the specs, so that it lists again.
var errFirstWatch = errors.New("the spec ends the first watch")

// seedReports writes count reports of a GPU failure, each with a new UUIDv7 name, to the database.
func seedReports(ctx context.Context, database string, count int) {
	GinkgoHelper()

	reports := make([]*incidentv1alpha1.IncidentReport, 0, count)

	for range count {
		report := gpuReport.DeepCopy()
		report.Name = uuid.Must(uuid.NewV7()).String()
		reports = append(reports, report)
	}

	Expect(apiservertesting.SeedReports(ctx, replicaSet, database, reports...)).To(Succeed())
}

// unlimitedLists records the errors of the lists with no limit of an informer.
type unlimitedLists struct {
	// mu guards errs.
	mu sync.Mutex
	// errs are the errors of the lists with no limit, nil for a list that succeeded.
	errs []error
}

// add records the error of a list with no limit.
func (l *unlimitedLists) add(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.errs = append(l.errs, err)
}

// results returns the errors of the lists with no limit, in order.
func (l *unlimitedLists) results() []error {
	l.mu.Lock()
	defer l.mu.Unlock()

	return append([]error(nil), l.errs...)
}

// informerListWatch returns the list and watch of reader, which records the lists with no limit and ends a first watch.
func informerListWatch(reader client.WithWatch, lists *unlimitedLists) *cache.ListWatch {
	var watches atomic.Int32

	return &cache.ListWatch{
		ListWithContextFunc: func(ctx context.Context, options metav1.ListOptions) (runtime.Object, error) {
			listOptions := &client.ListOptions{Raw: &options, Limit: options.Limit, Continue: options.Continue}
			list := &incidentv1alpha1.IncidentReportList{}
			err := reader.List(ctx, list, listOptions)

			if options.Limit == 0 {
				lists.add(err)
			}

			return list, err
		},
		WatchFuncWithContext: func(ctx context.Context, options metav1.ListOptions) (watch.Interface, error) {
			watchList := options.SendInitialEvents != nil && *options.SendInitialEvents
			firstWatch := !watchList && watches.Add(1) == 1

			if firstWatch {
				return nil, errFirstWatch
			}

			return reader.Watch(ctx, &incidentv1alpha1.IncidentReportList{}, &client.ListOptions{Raw: &options})
		},
	}
}

// The lists of the IncidentReports with no limit, on an apiserver of its own database of MongoDB.
var _ = Describe("A list of the IncidentReports with no limit", Ordered, func() {
	var (
		database  string
		listAdmin *rest.Config
	)

	BeforeAll(func(ctx SpecContext) {
		database = replicaSet.NewDatabase()

		testServer, err := apiservertesting.StartTestServer(
			ctx,
			serverKubeconfig,
			certDir,
			apiservertesting.Options{MongoDB: replicaSet},
			"--mongodb-database="+database,
		)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(testServer.Stop)

		listAdmin, err = testServer.AdminConfig(ctx, env, "apiserver-list-admin")
		Expect(err).NotTo(HaveOccurred())
	})

	It("lets an informer of a small history sync, and list again with no limit after a watch fails",
		func(ctx SpecContext) {
			seedReports(ctx, database, 2)

			lists := &unlimitedLists{}
			informer := cache.NewSharedIndexInformer(
				informerListWatch(incidentsClient(listAdmin), lists),
				&incidentv1alpha1.IncidentReport{},
				0,
				cache.Indexers{},
			)

			informerCtx, stop := context.WithCancel(ctx)
			DeferCleanup(stop)

			go informer.RunWithContext(informerCtx)

			Eventually(ctx, informer.HasSynced).
				WithTimeout(eventuallyTimeout).
				Should(BeTrue())
			Eventually(ctx, lists.results).
				WithTimeout(eventuallyTimeout).
				Should(ContainElement(BeNil()), "a list again with no limit succeeds")
			Expect(lists.results()).To(HaveEach(BeNil()))
			Expect(informer.GetStore().ListKeys()).To(HaveLen(2))
		},
	)

	It("reads a revision that is not older than the resourceVersion of a list with no limit, as with no limit before",
		func(ctx SpecContext) {
			earlier, err := listPage(listAdmin, nil)
			Expect(err).NotTo(HaveOccurred())

			seedReports(ctx, database, 1)

			later, err := listPage(listAdmin, map[string]string{"resourceVersion": earlier.ResourceVersion})
			Expect(err).NotTo(HaveOccurred())
			Expect(later.Items).To(HaveLen(len(earlier.Items) + 1))
		},
	)

	It("returns a history of 1000 reports in one list with no continue token, and refuses a history of 1001 "+
		"reports with BadRequest",
		func(ctx SpecContext) {
			before, err := listPage(listAdmin, nil)
			Expect(err).NotTo(HaveOccurred())

			seedReports(ctx, database, incidentreport.MaxListLimit-len(before.Items))

			all, err := listPage(listAdmin, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(all.Items).To(HaveLen(incidentreport.MaxListLimit))
			Expect(all.Continue).To(BeEmpty())

			seedReports(ctx, database, 1)

			_, err = listPage(listAdmin, nil)
			Expect(apierrors.IsBadRequest(err)).To(BeTrue(), "%v", err)
			Expect(err).To(MatchError(ContainSubstring(
				"the list holds more than 1000 incidentreports: set a limit and follow the continue token",
			)))
		},
	)
})
