package app_test

import (
	"context"
	"io"
	"net/http"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
)

// quietTime is the time in which a watch must send no more event.
const quietTime = time.Second

// watchReports starts a watch of the reports from resourceVersion as the user of config, until the end of the spec.
func watchReports(
	ctx context.Context,
	config *rest.Config,
	resourceVersion string,
	opts ...client.ListOption,
) watch.Interface {
	GinkgoHelper()

	listOptions := &client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: resourceVersion}}
	listOptions.ApplyOptions(opts)

	watcher, err := incidentsClient(config).Watch(ctx, &incidentv1alpha1.IncidentReportList{}, listOptions)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(watcher.Stop)

	return watcher
}

// addedReport returns the report of the next event of the watch, which must be ADDED.
func addedReport(watcher watch.Interface) *incidentv1alpha1.IncidentReport {
	GinkgoHelper()

	event := nextEvent(watcher)
	Expect(event.Type).To(Equal(watch.Added), "%v", event.Object)

	report, ok := event.Object.(*incidentv1alpha1.IncidentReport)
	Expect(ok).To(BeTrue(), "the event has a %T", event.Object)

	return report
}

// expectNoEvent checks that the watch sends no event for quietTime.
func expectNoEvent(watcher watch.Interface) {
	GinkgoHelper()

	Consistently(watcher.ResultChan()).
		WithTimeout(quietTime).
		ShouldNot(Receive())
}

// createReports creates a report of each node as the user of config, and returns the names of the reports in order.
func createReports(ctx context.Context, config *rest.Config, nodeNames ...string) []string {
	GinkgoHelper()

	var names []string

	for _, nodeName := range nodeNames {
		_, created, err := createReport(ctx, config, newReport(nodeName))
		Expect(err).NotTo(HaveOccurred())

		names = append(names, created.Name)
	}

	return names
}

// expectLaterReports checks that a watch from a list sends each later report of the writer once, in order.
func expectLaterReports(ctx context.Context, writerConfig, readerConfig *rest.Config) {
	GinkgoHelper()

	list, err := listReports(readerConfig, nil)
	Expect(err).NotTo(HaveOccurred())

	created := createReports(ctx, writerConfig, "node-watch-before")
	watcher := watchReports(ctx, readerConfig, list.ResourceVersion)
	created = append(created, createReports(ctx, writerConfig, "node-watch-after-1", "node-watch-after-2")...)

	var (
		watched          []string
		resourceVersions []uint64
	)

	for range created {
		report := addedReport(watcher)
		watched = append(watched, report.Name)
		resourceVersions = append(resourceVersions, revisionOf(report.ResourceVersion))
	}

	Expect(watched).To(Equal(created))
	Expect(resourceVersions).To(HaveEach(BeNumerically(">", revisionOf(list.ResourceVersion))))
	expectNoEvent(watcher)
}

// openWatch sends a watch of the reports with params as the user of config: a close of the body ends the watch.
func openWatch(ctx context.Context, config *rest.Config, params map[string]string) *http.Response {
	GinkgoHelper()

	httpClient, err := rest.HTTPClientFor(config)
	Expect(err).NotTo(HaveOccurred())

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, config.Host+groupVersionPath+"/incidentreports", nil)
	Expect(err).NotTo(HaveOccurred())

	query := request.URL.Query()
	query.Set("watch", "true")

	for key, value := range params {
		query.Set(key, value)
	}

	request.URL.RawQuery = query.Encode()

	response, err := httpClient.Do(request)
	Expect(err).NotTo(HaveOccurred())

	return response
}

// The watch of the IncidentReports, through the generic store and with no watch cache, in the MongoDB mode.
var _ = Describe("The watch of the IncidentReports in the MongoDB mode", func() {
	It("sends a reader with the reader role of the chart each report that a writer creates after a list, from the "+
		"resourceVersion of the list",
		func(ctx SpecContext) {
			expectLaterReports(ctx, writer, reader)
		},
	)

	It("sends only the reports that the label selector of the watch selects", func(ctx SpecContext) {
		list, err := listReports(reader, nil)
		Expect(err).NotTo(HaveOccurred())

		watcher := watchReports(ctx, reader, list.ResourceVersion, client.MatchingLabels{"example.com/pool": "watched"})
		createReports(ctx, writer, "node-watch-not-selected")

		selected := newReport("node-watch-selected")
		selected.Labels = map[string]string{"example.com/pool": "watched"}

		_, created, err := createReport(ctx, writer, selected)
		Expect(err).NotTo(HaveOccurred())

		Expect(addedReport(watcher).Name).To(Equal(created.Name))
		expectNoEvent(watcher)
	})

	DescribeTable("refuses a watch that asks for initial events with 400 BadRequest: the history has no retention",
		func(ctx SpecContext, params map[string]string) {
			response := openWatch(ctx, reader, params)

			body, err := io.ReadAll(response.Body)
			Expect(err).NotTo(HaveOccurred())
			Expect(response.Body.Close()).To(Succeed())

			Expect(response.StatusCode).To(Equal(http.StatusBadRequest), string(body))
			Expect(string(body)).To(ContainSubstring("a watch of incidentreports needs the resourceVersion of a list"))
		},
		Entry("a watch with no resourceVersion", map[string]string{}),
		Entry("a watch from the resourceVersion 0", map[string]string{"resourceVersion": "0"}),
		Entry("sendInitialEvents at a resourceVersion", map[string]string{
			"resourceVersion":      "1",
			"resourceVersionMatch": "NotOlderThan",
			"sendInitialEvents":    "true",
		}),
	)

	It("syncs the informer of a reader with one list, and sends it each later report through its watch: the apiserver "+
		"refuses the watch list of the informer, so the informer lists, then watches",
		func(ctx SpecContext) {
			reports := cache.NewListWatchFromClient(
				groupClient(reader),
				"incidentreports",
				metav1.NamespaceAll,
				fields.Everything(),
			)

			var lists atomic.Int64

			countedLists := &cache.ListWatch{
				ListWithContextFunc: func(ctx context.Context, options metav1.ListOptions) (runtime.Object, error) {
					lists.Add(1)

					return reports.ListWithContextFunc(ctx, options)
				},
				WatchFuncWithContext: reports.WatchFuncWithContext,
			}
			informer := cache.NewSharedIndexInformer(countedLists, &incidentv1alpha1.IncidentReport{}, 0, cache.Indexers{})

			informerCtx, stopInformer := context.WithCancel(ctx)
			DeferCleanup(stopInformer)

			go informer.RunWithContext(informerCtx)

			Eventually(informer.HasSynced).Should(BeTrue())

			created := createReports(ctx, writer, "node-watch-informer")
			informed := func() bool {
				_, exists, err := informer.GetStore().GetByKey(created[0])

				return err == nil && exists
			}

			Eventually(informed).Should(BeTrue())
			Expect(lists.Load()).To(BeEquivalentTo(1))
		},
	)
})

// The limit of the watches of the IncidentReports of one replica.
var _ = Describe("The limit of the watches of the IncidentReports", func() {
	It("refuses a watch over --history-max-watches with 429 TooManyRequests and a Retry-After of 1 second, and serves "+
		"a watch again after a watch ends",
		func(ctx SpecContext) {
			limited, err := apiservertesting.StartTestServer(
				ctx,
				serverKubeconfig,
				certDir,
				apiservertesting.Options{MongoDB: replicaSet},
				"--history-max-watches=1",
			)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(limited.Stop)

			limitedAdmin, err := limited.AdminConfig(ctx, env, "apiserver-watch-limit-admin")
			Expect(err).NotTo(HaveOccurred())

			list, err := listReports(limitedAdmin, nil)
			Expect(err).NotTo(HaveOccurred())

			fromList := map[string]string{"resourceVersion": list.ResourceVersion}

			served := openWatch(ctx, limitedAdmin, fromList)
			Expect(served.StatusCode).To(Equal(http.StatusOK))

			refused := openWatch(ctx, limitedAdmin, fromList)
			Expect(refused.Body.Close()).To(Succeed())
			Expect(refused.StatusCode).To(Equal(http.StatusTooManyRequests))
			Expect(refused.Header.Get("Retry-After")).To(Equal("1"))

			Expect(served.Body.Close()).To(Succeed())

			watchCode := func() int {
				response := openWatch(ctx, limitedAdmin, fromList)
				Expect(response.Body.Close()).To(Succeed())

				return response.StatusCode
			}

			Eventually(watchCode).Should(Equal(http.StatusOK))
		},
	)
})
