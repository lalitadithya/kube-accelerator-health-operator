package incidentservice

import (
	"context"
	"database/sql"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/convert"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/history"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/registry/incidentreport"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// historyOptions are the options of the history of the specs. One worker writes all the reports in the order of its
// queue.
var historyOptions = history.Options{QueueSize: 100, Workers: 1, Timeout: 10 * time.Second, CacheSize: 100}

// newHistory returns a writer of the history to storage with the options.
func newHistory(storage *incidentreport.REST, opts history.Options) *history.Writer {
	GinkgoHelper()

	writer, err := history.NewWriter(storage, opts)
	Expect(err).NotTo(HaveOccurred())

	return writer
}

// runHistory returns a writer of the history, as newHistory does, and runs it until the end of the spec.
func runHistory(storage *incidentreport.REST, opts history.Options) *history.Writer {
	GinkgoHelper()

	writer := newHistory(storage, opts)
	ctx, cancel := context.WithCancel(context.Background())
	finished := make(chan struct{})

	go func() {
		defer GinkgoRecover()
		defer close(finished)

		Expect(writer.Run(ctx)).To(Succeed())
	}()

	DeferCleanup(func() {
		cancel()
		Eventually(finished).Should(BeClosed())
	})

	return writer
}

// storageHas returns a function that reports whether the storage has the report of the incident, with the name that
// the storage gives to it.
func storageHas(ctx context.Context, incident *incidentv1.Incident) func() bool {
	GinkgoHelper()

	spec, err := convert.IncidentReportSpec(incident)
	Expect(err).NotTo(HaveOccurred())

	hash, err := v1alpha1.Hash(&spec)
	Expect(err).NotTo(HaveOccurred())

	return func() bool {
		_, err := reports.Get(genericapirequest.WithNamespace(ctx, metav1.NamespaceNone), hash[:v1alpha1.NameLength],
			&metav1.GetOptions{})

		return err == nil
	}
}

// closedReports returns a storage of the reports that is closed, as at the shutdown of the apiserver. Each write
// fails at once: the storage is down.
func closedReports(context.Context) *incidentreport.REST {
	GinkgoHelper()

	storage := newReports(filepath.Join(GinkgoT().TempDir(), "incidentreports.db"))
	storage.Destroy()

	return storage
}

// lockedReports returns a storage of the reports that does not answer: another connection holds the write lock of its
// SQLite file until the end of the spec. Each write waits for the busy timeout of the driver, 10 seconds, and then
// fails.
func lockedReports(ctx context.Context) *incidentreport.REST {
	GinkgoHelper()

	path := filepath.Join(GinkgoT().TempDir(), "incidentreports.db")
	storage := newReports(path)

	db, err := sql.Open("sqlite", path)
	Expect(err).NotTo(HaveOccurred())

	conn, err := db.Conn(ctx)
	Expect(err).NotTo(HaveOccurred())

	_, err = conn.ExecContext(ctx, "BEGIN IMMEDIATE")
	Expect(err).NotTo(HaveOccurred())

	DeferCleanup(func(ctx SpecContext) {
		_, err := conn.ExecContext(ctx, "ROLLBACK")
		Expect(err).NotTo(HaveOccurred())
		Expect(conn.Close()).To(Succeed())
		Expect(db.Close()).To(Succeed())
	})

	return storage
}

var _ = Describe("The history of the incident service", func() {
	It("writes each incident of a node to the history after the write of its Incident", func(ctx SpecContext) {
		name := uniqueName("history")
		createNode(ctx, name)
		cleanupIncident(name)

		incidents := []*incidentv1.Incident{failure(name, "DeviceFellOffBus"), failure(name, "GpuXidError")}

		Expect(report(ctx, NewIncidentService(env.Client, runHistory(reports, historyOptions)), incidents...)).
			To(Succeed())
		Expect(getIncident(ctx, name).Spec.Incidents[0].Impact[0].Reasons).To(ConsistOf("DeviceFellOffBus",
			"GpuXidError"))

		for _, incident := range incidents {
			Eventually(ctx, storageHas(ctx, incident)).Should(BeTrue())
		}
	})

	// The Incident has no measurements, so a new measurement changes nothing in the Incident. It is a new report for
	// the history. The storage of the reports, not the Incident, drops a heartbeat.
	It("writes the incidents of a batch that changes nothing in the Incident", func(ctx SpecContext) {
		name := uniqueName("unchanged")
		createNode(ctx, name)
		cleanupIncident(name)

		s := NewIncidentService(env.Client, runHistory(reports, historyOptions))
		Expect(report(ctx, s, failure(name, "GpuXidError"))).To(Succeed())

		version := getIncident(ctx, name).ResourceVersion

		xid, err := anypb.New(wrapperspb.Int64(79))
		Expect(err).NotTo(HaveOccurred())

		withXID := failure(name, "GpuXidError")
		withXID.Measurements = map[string]*anypb.Any{"xid": xid}

		Expect(report(ctx, s, withXID)).To(Succeed())
		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(version))
		Eventually(ctx, storageHas(ctx, withXID)).Should(BeTrue())
	})

	// Report writes the nodes in the order of their names, and stops at the first write that fails. The plugin sends
	// the batch again.
	It("writes nothing for a node whose write fails, and writes the incidents of the nodes before it",
		func(ctx SpecContext) {
			suffix := utilrand.String(6)
			written, missing := "history-a-"+suffix, "history-b-"+suffix
			createNode(ctx, written)
			cleanupIncident(written)
			cleanupIncident(missing)

			s := NewIncidentService(env.Client, runHistory(reports, historyOptions))
			Expect(report(ctx, s, failure(written, "DeviceFellOffBus"), failure(missing, "DeviceFellOffBus"))).
				To(beUnavailable("the Node does not exist"))

			// The worker writes the reports in the order of its queue. When the storage has a later report, it has
			// each report that came before it.
			later := failure(written, "GpuXidError")
			Expect(report(ctx, s, later)).To(Succeed())
			Eventually(ctx, storageHas(ctx, later)).Should(BeTrue())

			Expect(storageHas(ctx, failure(written, "DeviceFellOffBus"))()).To(BeTrue())
			Expect(storageHas(ctx, failure(missing, "DeviceFellOffBus"))()).To(BeFalse())
		})

	// The writer does not run, so its queue stays full. The history counts the drops (package history).
	It("replies when the queue of the history is full, and writes the Incident", func(ctx SpecContext) {
		name := uniqueName("full")
		createNode(ctx, name)
		cleanupIncident(name)

		opts := historyOptions
		opts.QueueSize = 1
		s := NewIncidentService(env.Client, newHistory(reports, opts))

		Expect(report(ctx, s, failure(name, "Reason0"), failure(name, "Reason1"), failure(name, "Reason2"))).
			To(Succeed())
		Expect(getIncident(ctx, name).Spec.Incidents[0].Impact[0].Reasons).To(ConsistOf("Reason0", "Reason1",
			"Reason2"))
	})

	// A write of the history can take up to its timeout of one minute. The replies come long before.
	DescribeTable("replies at once and writes the Incident when the storage cannot take the reports",
		func(ctx SpecContext, storage func(context.Context) *incidentreport.REST) {
			name := uniqueName("no-storage")
			createNode(ctx, name)
			cleanupIncident(name)

			opts := historyOptions
			opts.Timeout = time.Minute
			s := NewIncidentService(env.Client, runHistory(storage(ctx), opts))

			// The second report comes while the history waits for the answer to the first.
			start := time.Now()

			Expect(report(ctx, s, failure(name, "DeviceFellOffBus"))).To(Succeed())
			Expect(report(ctx, s, failure(name, "GpuXidError"))).To(Succeed())
			Expect(time.Since(start)).To(BeNumerically("<", 5*time.Second))

			Expect(getIncident(ctx, name).Spec.Incidents[0].Impact[0].Reasons).To(ConsistOf("DeviceFellOffBus",
				"GpuXidError"))
		},
		Entry("a storage that is down", closedReports),
		Entry("a storage that does not answer", lockedReports),
	)
})
