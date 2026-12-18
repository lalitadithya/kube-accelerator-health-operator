package history

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr/funcr"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
	metainternalversion "k8s.io/apimachinery/pkg/apis/meta/internalversion"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/convert"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/registry/incidentreport"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/sqlite"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// testOptions are the options of the Writers of the specs: limits that the specs do not reach.
var testOptions = Options{QueueSize: 100, Workers: 4, Timeout: 10 * time.Second, CacheSize: 100}

// uniqueName returns a name for a node of one spec: the specs share the apiserver.
func uniqueName(prefix string) string {
	return prefix + "-" + utilrand.String(6)
}

// failure is a critical failure of the node, as a health check reports it, with the reason.
func failure(node, reason string) *incidentv1.Incident {
	return &incidentv1.Incident{
		Impact: &incidentv1.Impact{Scope: incidentv1.ScopeType_NODE, ComponentKind: "node",
			Identifier: &incidentv1.Impact_Name{Name: node}, Node: node},
		Agent:  "health-check",
		Reason: reason,
		Status: incidentv1.IncidentStatus_CRITICAL,
		RecoveryLadder: []*incidentv1.RecoveryStep{
			{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REBOOT"},
		},
	}
}

// failures returns count failures of the node, each with its own reason.
func failures(node string, count int) []*incidentv1.Incident {
	incidents := make([]*incidentv1.Incident, 0, count)
	for i := range count {
		incidents = append(incidents, failure(node, fmt.Sprintf("Reason%d", i)))
	}

	return incidents
}

// specOf returns the spec of the report of the incident.
func specOf(incident *incidentv1.Incident) v1alpha1.IncidentReportSpec {
	GinkgoHelper()

	spec, err := convert.IncidentReportSpec(incident)
	Expect(err).NotTo(HaveOccurred())

	return spec
}

// hashOf returns the full hash of the report of the incident.
func hashOf(incident *incidentv1.Incident) string {
	GinkgoHelper()

	spec := specOf(incident)
	hash, err := v1alpha1.Hash(&spec)
	Expect(err).NotTo(HaveOccurred())

	return hash
}

// nameOf returns the name that the storage gives to the report of the incident.
func nameOf(incident *incidentv1.Incident) string {
	GinkgoHelper()

	return hashOf(incident)[:v1alpha1.NameLength]
}

// readContext returns ctx with the namespace of a request for a cluster-scoped resource: none.
func readContext(ctx context.Context) context.Context {
	return genericapirequest.WithNamespace(ctx, metav1.NamespaceNone)
}

// stored returns the report with the name from the storage.
func stored(ctx context.Context, name string) (*v1alpha1.IncidentReport, error) {
	obj, err := reports.Get(readContext(ctx), name, &metav1.GetOptions{})
	if err != nil {
		return nil, err
	}

	return obj.(*v1alpha1.IncidentReport), nil
}

// list returns all the reports of the storage, with the resourceVersion of the list.
func list(ctx context.Context) *v1alpha1.IncidentReportList {
	GinkgoHelper()

	obj, err := reports.List(readContext(ctx), &metainternalversion.ListOptions{})
	Expect(err).NotTo(HaveOccurred())

	return obj.(*v1alpha1.IncidentReportList)
}

// newWriter returns a Writer of the storage with the options. Its summaries do not set the counts to zero during a
// spec.
func newWriter(storage *incidentreport.REST, opts Options) *Writer {
	GinkgoHelper()

	w, err := NewWriter(storage, opts)
	Expect(err).NotTo(HaveOccurred())

	w.summaryInterval = time.Hour

	return w
}

// run runs s until the cancel, or until the end of the spec. The logger of ctx gets the log of s. run returns the
// cancel, and a channel that closes when Run returns.
func run(ctx context.Context, s *Writer) (context.CancelFunc, <-chan struct{}) {
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	finished := make(chan struct{})

	var err error

	go func() {
		defer GinkgoRecover()

		err = s.Run(runCtx)
		close(finished)
	}()

	DeferCleanup(func() {
		cancel()
		Eventually(finished).Should(BeClosed())
		Expect(err).NotTo(HaveOccurred())
	})

	return cancel, finished
}

// count returns the count of the outcome since the last summary of s.
func count(s *Writer, o outcome) int64 {
	return s.counts[o].Load()
}

// countFunc returns a function that returns the count of the outcome, for Eventually.
func countFunc(s *Writer, o outcome) func() int64 {
	return func() int64 { return count(s, o) }
}

// queued returns the number of reports in the queues of s.
func queued(s *Writer) int {
	total := 0
	for _, queue := range s.queues {
		total += len(queue)
	}

	return total
}

// closedReports returns a storage of the reports that is closed, as at the shutdown of the apiserver. Each write
// fails at once: the storage is down.
func closedReports() *incidentreport.REST {
	GinkgoHelper()

	storage := newReports(sqliteDecorator())
	storage.Destroy()

	return storage
}

// lockedReports returns a storage of the reports that does not answer: another connection holds the write lock of its
// SQLite file until the end of the spec. A write waits for the lock, up to the busy timeout of the driver, and it
// ends at once when its context ends.
func lockedReports(ctx context.Context) *incidentreport.REST {
	GinkgoHelper()

	path := filepath.Join(GinkgoT().TempDir(), "incidentreports.db")
	storage := newReports(sqlite.NewDecorator(path))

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

// logLines keeps the lines of a logger at the level 2 and below.
type logLines struct {
	mu    sync.Mutex
	lines []string
}

// context returns ctx with a logger that writes to l.
func (l *logLines) context(ctx context.Context) context.Context {
	return klog.NewContext(ctx, funcr.New(func(_, args string) {
		l.mu.Lock()
		defer l.mu.Unlock()

		l.lines = append(l.lines, args)
	}, funcr.Options{Verbosity: 2}))
}

// get returns the lines of l.
func (l *logLines) get() []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return append([]string(nil), l.lines...)
}

// haveLine succeeds for lines with a line that has the message and each of the key-value pairs, in the format of
// funcr: "msg"="the message" "key"=value.
func haveLine(message string, pairs ...string) OmegaMatcher {
	matchers := []OmegaMatcher{ContainSubstring(fmt.Sprintf("%q=%q", "msg", message))}
	for _, pair := range pairs {
		matchers = append(matchers, ContainSubstring(pair))
	}

	return ContainElement(And(matchers...))
}

// collidingFailures returns two failures of the node with the same name and different full hashes. A name has 7 hexadecimal
// characters, so about 20,000 reasons give two reports with the same name. The search tries the same reasons each
// time, so it finds the same two failures.
func collidingFailures(node string) (first, second *incidentv1.Incident) {
	GinkgoHelper()

	seen := map[string]*incidentv1.Incident{}

	for i := range 1_000_000 {
		incident := failure(node, fmt.Sprintf("Collision%d", i))
		name := nameOf(incident)

		if earlier, ok := seen[name]; ok {
			return earlier, incident
		}

		seen[name] = incident
	}

	Fail("no collision in 1,000,000 reports")

	return nil, nil
}

var _ = Describe("The history of the incidents", func() {
	It("creates a report with each field of the incident, with the name that the storage gives to it",
		func(ctx SpecContext) {
			s := newWriter(reports, testOptions)
			run(ctx, s)

			node := uniqueName("node")
			incident := failure(node, "GpuXidError")
			incident.Measurements = map[string]*anypb.Any{"xid": measurement(wrapperspb.Int64(79))}
			incident.StartTimestampUtc = timestamppb.New(time.Now().Truncate(time.Second))
			incident.ValidationTests = []string{"dcgm-diag"}

			s.Enqueue(ctx, node, []*incidentv1.Incident{incident})

			Eventually(countFunc(s, created)).Should(BeEquivalentTo(1))

			report, err := stored(ctx, nameOf(incident))
			Expect(err).NotTo(HaveOccurred())
			Expect(report.Annotations).To(HaveKeyWithValue(v1alpha1.HashAnnotation, hashOf(incident)))

			Expect(report.Spec).To(BeComparableTo(specOf(incident)))
		})

	It("writes a report once: a copy that the replica wrote recently costs no write", func(ctx SpecContext) {
		s := newWriter(reports, testOptions)
		run(ctx, s)

		node := uniqueName("node")
		incident := failure(node, "DeviceFellOffBus")

		s.Enqueue(ctx, node, []*incidentv1.Incident{incident})
		Eventually(countFunc(s, created)).Should(BeEquivalentTo(1))

		before := list(ctx)

		// The cache answers in Enqueue, so no copy enters the queue.
		s.Enqueue(ctx, node, []*incidentv1.Incident{failure(node, "DeviceFellOffBus")})
		Expect(count(s, cached)).To(BeEquivalentTo(1))
		Expect(queued(s)).To(BeZero())

		Expect(list(ctx).ResourceVersion).To(Equal(before.ResourceVersion))
		Expect(count(s, heartbeat)).To(BeZero())
	})

	// Two replicas of the apiserver can get the same report, for example after a plugin connects to another replica.
	It("counts the AlreadyExists of a report that another replica wrote as a heartbeat, and caches it",
		func(ctx SpecContext) {
			first, second := newWriter(reports, testOptions), newWriter(reports, testOptions)
			run(ctx, first)
			run(ctx, second)

			node := uniqueName("node")
			incident := failure(node, "DeviceFellOffBus")

			first.Enqueue(ctx, node, []*incidentv1.Incident{incident})
			Eventually(countFunc(first, created)).Should(BeEquivalentTo(1))

			second.Enqueue(ctx, node, []*incidentv1.Incident{incident})
			Eventually(countFunc(second, heartbeat)).Should(BeEquivalentTo(1))
			Expect(count(second, failed)).To(BeZero())

			second.Enqueue(ctx, node, []*incidentv1.Incident{incident})
			Expect(count(second, cached)).To(BeEquivalentTo(1))
		})

	It("counts the Conflict of a report with the name of another report as a collision, and caches it",
		func(ctx SpecContext) {
			s := newWriter(reports, testOptions)
			run(ctx, s)

			node := uniqueName("collision")
			first, second := collidingFailures(node)
			Expect(nameOf(second)).To(Equal(nameOf(first)))

			s.Enqueue(ctx, node, []*incidentv1.Incident{first, second})
			Eventually(countFunc(s, collision)).Should(BeEquivalentTo(1))
			Expect(count(s, created)).To(BeEquivalentTo(1))
			Expect(count(s, failed)).To(BeZero())

			// The storage keeps the first report.
			report, err := stored(ctx, nameOf(first))
			Expect(err).NotTo(HaveOccurred())
			Expect(report.Annotations).To(HaveKeyWithValue(v1alpha1.HashAnnotation, hashOf(first)))

			s.Enqueue(ctx, node, []*incidentv1.Incident{second})
			Expect(count(s, cached)).To(BeEquivalentTo(1))
		})

	// The gRPC API accepts these incidents, but the storage refuses their reports.
	DescribeTable("skips an incident with no valid report, counts it, and queues nothing",
		func(ctx SpecContext, change func(*incidentv1.Incident)) {
			s := newWriter(reports, testOptions)

			node := uniqueName("node")
			incident := failure(node, "DeviceFellOffBus")
			change(incident)

			s.Enqueue(ctx, node, []*incidentv1.Incident{incident})
			Expect(count(s, invalid)).To(BeEquivalentTo(1))
			Expect(queued(s)).To(BeZero())
		},
		Entry("no agent", func(incident *incidentv1.Incident) { incident.Agent = "" }),
		Entry("a recovery step with no action", func(incident *incidentv1.Incident) {
			incident.RecoveryLadder[0].SuggestedAction = ""
		}),
		Entry("a reason longer than 1024 bytes", func(incident *incidentv1.Incident) {
			incident.Reason = strings.Repeat("R", 1025)
		}),
		Entry("a status that the API does not name", func(incident *incidentv1.Incident) {
			incident.Status = incidentv1.IncidentStatus(7)
		}),
		Entry("a measurement of a type that the apiserver does not know", func(incident *incidentv1.Incident) {
			incident.Measurements = map[string]*anypb.Any{"temperature": {
				TypeUrl: "type.googleapis.com/example.GpuTemperature", Value: []byte{0x08, 0x57}}}
		}),
		Entry("a measurement that is not a google.protobuf.Any in its JSON form", func(incident *incidentv1.Incident) {
			incident.Measurements = map[string]*anypb.Any{"empty": {}}
		}),
	)

	// The Writer does not run, so no worker takes a report from its queue.
	It("drops a report that finds the queue of its worker full, and counts it", func(ctx SpecContext) {
		opts := testOptions
		opts.QueueSize, opts.Workers = 2, 1
		s := newWriter(reports, opts)

		node := uniqueName("node")
		s.Enqueue(ctx, node, failures(node, 5))

		Expect(queued(s)).To(Equal(2))
		Expect(count(s, dropped)).To(BeEquivalentTo(3))
	})

	It("writes the reports of each node in the order of its queue", func(ctx SpecContext) {
		s := newWriter(reports, testOptions)
		nodes := []string{uniqueName("order"), uniqueName("order"), uniqueName("order")}

		for i := range 5 {
			for _, node := range nodes {
				s.Enqueue(ctx, node, []*incidentv1.Incident{failure(node, fmt.Sprintf("Reason%d", i))})
			}
		}

		run(ctx, s)
		Eventually(countFunc(s, created)).Should(BeEquivalentTo(15))

		// The resourceVersion of a report is the revision of its create in the storage.
		for _, node := range nodes {
			var revisions []uint64

			for _, incident := range failures(node, 5) {
				report, err := stored(ctx, nameOf(incident))
				Expect(err).NotTo(HaveOccurred())

				revision, err := strconv.ParseUint(report.ResourceVersion, 10, 64)
				Expect(err).NotTo(HaveOccurred())

				revisions = append(revisions, revision)
			}

			Expect(slices.IsSorted(revisions)).To(BeTrue(), "the revisions of the reports of node %s: %v", node,
				revisions)
		}
	})

	// The apiserver stops the history after its gRPC server, and before it closes the storages. A write in flight
	// does not delay the stop.
	It("stops at once at the end of its context, drops the reports in its queues, and logs their count",
		func(ctx SpecContext) {
			opts := testOptions
			opts.Workers, opts.Timeout = 1, time.Minute
			s := newWriter(lockedReports(ctx), opts)

			var log logLines

			cancel, finished := run(log.context(ctx), s)

			node := uniqueName("node")
			s.Enqueue(ctx, node, failures(node, 5))

			// The worker waits in its first write.
			Eventually(func() int { return queued(s) }).Should(Equal(4))

			stopped := time.Now()

			cancel()
			Eventually(finished).Should(BeClosed())
			Expect(time.Since(stopped)).To(BeNumerically("<", 5*time.Second))

			Expect(log.get()).To(haveLine("Stopped the history: dropped the reports in its queue", `"dropped"=4`))
			Expect(log.get()).To(haveLine("Wrote the history", `"dropped"=5`, `"failed"=0`))

			s.Enqueue(ctx, node, []*incidentv1.Incident{failure(node, "AfterTheStop")})
			Expect(count(s, dropped)).To(BeEquivalentTo(1))
		})

	// A failed write has no log line of its own at the level 2, and the Writer does not try it again.
	It("counts a failed write, and logs it only in the summary of the counts, at the level 2",
		func(ctx SpecContext) {
			s := newWriter(closedReports(), testOptions)
			s.summaryInterval = 100 * time.Millisecond

			var log logLines

			run(log.context(ctx), s)

			node := uniqueName("node")
			s.Enqueue(ctx, node, []*incidentv1.Incident{failure(node, "DeviceFellOffBus")})

			Eventually(log.get).Should(haveLine("Wrote the history", `"created"=0`, `"failed"=1`,
				`"lastFailure"=`))
			Expect(log.get()).NotTo(ContainElement(ContainSubstring("Wrote a report of the history")))

			// The cache keeps no failed report, so a copy goes to the storage again.
			s.Enqueue(ctx, node, []*incidentv1.Incident{failure(node, "DeviceFellOffBus")})
			Eventually(func() int {
				lines := 0

				for _, line := range log.get() {
					if strings.Contains(line, `"failed"=1`) {
						lines++
					}
				}

				return lines
			}).Should(Equal(2))
		})
})

// measurement returns value as a google.protobuf.Any.
func measurement(value *wrapperspb.Int64Value) *anypb.Any {
	GinkgoHelper()

	measurement, err := anypb.New(value)
	Expect(err).NotTo(HaveOccurred())

	return measurement
}
