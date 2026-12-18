// Package history writes the incidents that the incident service accepts as IncidentReports: the history of the
// incidents. It writes them in process, to the storage that serves the API of the IncidentReports. Thus a report gets
// the name, the hash and the answers of a create through the API. The history is best effort, so it never delays or
// changes the reply of the gRPC API. The service queues the reports, and a few workers write them later. The history
// drops a report that finds the queue full, and it does not try a failed write again.
package history

import (
	"context"
	"fmt"
	"hash/fnv"
	"sync"
	"sync/atomic"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/klog/v2"
	"k8s.io/utils/lru"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion/validation"
	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/convert"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/registry/incidentreport"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// summaryInterval is the time between two summaries of the counts in the log.
const summaryInterval = time.Minute

// Options are the options of a Writer. The flags of the apiserver set them.
type Options struct {
	// QueueSize is the number of reports that wait for a write. Each worker has an equal part of the queue. It is at
	// least Workers.
	QueueSize int

	// Workers is the number of workers that write the reports. Each worker writes one report at a time. It is at
	// least 1.
	Workers int

	// Timeout is the longest time of one write.
	Timeout time.Duration

	// CacheSize is the number of hashes of reports that the cache keeps. It is at least 1. When the cache is full, a
	// new hash removes the hash that had no hit for the longest time.
	CacheSize int
}

// outcome is the outcome of a report. The Writer counts the outcomes.
type outcome int

// The outcomes of a report.
const (
	// created is a report that the storage created.
	created outcome = iota
	// heartbeat is a report that the storage has: AlreadyExists.
	heartbeat
	// collision is a report with the name of another report: Conflict. The history drops the report, and counts it.
	// A fresh install rarely holds enough reports for a collision: see v1alpha1.NameLength.
	collision
	// cached is a report that the replica wrote recently. It is not written again.
	cached
	// dropped is a report that found the queue full, or the Writer stopped.
	dropped
	// invalid is an incident with no valid report, or a report that the storage refuses.
	invalid
	// failed is a write that failed, for example after the timeout.
	failed
	// outcomes is the number of outcomes.
	outcomes
)

// outcomeNames are the names of the outcomes in the log.
var outcomeNames = [outcomes]string{"created", "heartbeat", "collision", "cached", "dropped", "invalid", "failed"}

// Writer queues the reports of the incidents that the incident service accepts, and writes them to the storage of the
// IncidentReports. Each worker has its own queue, and each node has a fixed worker. A worker writes one report at a
// time, so the storage gets the reports of a node in the order of the queue.
// NVSentinel: platform-connectors/pkg/connectors/grpcsink/grpc_sink_connector.go: GRPCSinkConnector
type Writer struct {
	// reports is the storage of the IncidentReports that the API serves.
	reports *incidentreport.REST

	// timeout is the longest time of one write.
	timeout time.Duration

	// queues are the queues of the workers.
	queues []chan entry

	// cache holds the full hashes of the reports that the storage has. The storage never deletes a report, so a hash
	// in the cache stays true.
	cache *lru.Cache

	// mu protects stopped. A queue takes a report under the read lock, so no report enters a queue after the stop.
	mu      sync.RWMutex
	stopped bool

	// counts are the counts of the outcomes since the last summary.
	counts [outcomes]atomic.Int64

	// lastFailure is the error of the last failed write since the last summary.
	lastFailure atomic.Pointer[string]

	// summaryInterval is the time between two summaries of the counts.
	summaryInterval time.Duration
}

// entry is a report in a queue.
type entry struct {
	// node is the node of the report, for the log.
	node string

	// hash is the full hash of the spec of the report.
	hash string

	report *v1alpha1.IncidentReport
}

// NewWriter returns a Writer that creates the reports in the storage reports, which serves the API of the
// IncidentReports.
func NewWriter(reports *incidentreport.REST, opts Options) (*Writer, error) {
	if opts.Workers < 1 || opts.QueueSize < opts.Workers || opts.CacheSize < 1 {
		return nil, fmt.Errorf("the history needs at least one worker, a queue size of at least the number of "+
			"workers, and a cache size of at least 1, got %+v", opts)
	}

	queues := make([]chan entry, opts.Workers)
	for i := range queues {
		queues[i] = make(chan entry, opts.QueueSize/opts.Workers)
	}

	return &Writer{
		reports:         reports,
		timeout:         opts.Timeout,
		queues:          queues,
		cache:           lru.New(opts.CacheSize),
		summaryInterval: summaryInterval,
	}, nil
}

// Enqueue converts the incidents of a node to reports, and queues each report that the replica did not write
// recently. The reports keep the order of the incidents. Enqueue never blocks and never fails: it drops a report that
// finds the queue of its worker full, and it skips an invalid report.
func (w *Writer) Enqueue(ctx context.Context, node string, incidents []*incidentv1.Incident) {
	logger := klog.FromContext(ctx)
	queue := w.queues[w.worker(node)]

	for _, incident := range incidents {
		e, err := newEntry(node, incident)
		if err != nil {
			w.counts[invalid].Add(1)
			logger.V(4).Info("Skipped an invalid report of the history", "node", node, "err", err)

			continue
		}

		if _, ok := w.cache.Get(e.hash); ok {
			w.counts[cached].Add(1)
			continue
		}

		if !w.add(queue, e) {
			w.counts[dropped].Add(1)
			logger.V(4).Info("Dropped a report of the history: the queue is full, or the history stopped",
				"node", node, "incidentReport", e.hash[:v1alpha1.NameLength])
		}
	}
}

// newEntry converts an incident to a report, and checks it with the validation of the storage. It also computes the
// hash that names the report.
func newEntry(node string, incident *incidentv1.Incident) (entry, error) {
	spec, err := convert.IncidentReportSpec(incident)
	if err != nil {
		return entry{}, err
	}

	report := &v1alpha1.IncidentReport{Spec: spec}
	if errs := validation.ValidateIncidentReport(report); len(errs) > 0 {
		return entry{}, errs.ToAggregate()
	}

	hash, err := v1alpha1.Hash(&spec)
	if err != nil {
		return entry{}, err
	}

	return entry{node: node, hash: hash, report: report}, nil
}

// worker returns the worker of the node: a hash of its name. The hash keeps 31 bits, so it is a positive int on each
// platform.
func (w *Writer) worker(node string) int {
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(node)) // A write to a hash never fails.

	return int(hash.Sum32()>>1) % len(w.queues)
}

// add adds e to queue, unless the queue is full or the Writer stopped. It never blocks.
// Kubernetes: staging/src/k8s.io/apiserver/plugin/pkg/audit/buffered/buffered.go: bufferedBackend.ProcessEvents
func (w *Writer) add(queue chan<- entry, e entry) bool {
	w.mu.RLock()
	defer w.mu.RUnlock()

	if w.stopped {
		return false
	}

	select {
	case queue <- e:
		return true
	default:
		return false
	}
}

// Run runs the workers until ctx ends, and logs a summary of the counts at the level 2 each minute. At the end, it
// cancels the writes of the workers, drops the reports in the queues, and logs their count. The apiserver ends ctx
// after its gRPC server stops, so no request queues a report after Run.
func (w *Writer) Run(ctx context.Context) error {
	var wg sync.WaitGroup

	for _, queue := range w.queues {
		wg.Go(func() { w.work(ctx, queue) })
	}

	ticker := time.NewTicker(w.summaryInterval)
	defer ticker.Stop()

	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case <-ticker.C:
			w.summary(ctx)
		}
	}

	wg.Wait()
	w.stop(ctx)

	return nil
}

// work writes the reports of a queue, one at a time, until ctx ends.
// NVSentinel: platform-connectors/pkg/connectors/grpcsink/grpc_sink_connector.go: GRPCSinkConnector.FetchAndProcessHealthMetric
func (w *Writer) work(ctx context.Context, queue <-chan entry) {
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case e := <-queue:
			w.write(ctx, e)
		}
	}
}

// write creates the report in the storage, and counts the outcome. The create runs the strategy of the API: the name,
// the hash annotation and the checks. The cache keeps the hash of each report with a final answer, so that its copies
// cost no write. AlreadyExists and Conflict are such answers, not errors. The Writer does not try a failed write
// again: a later copy of the report can succeed. The write does not go through the HTTP API, so it has no admission,
// no audit and no managed fields.
// NVSentinel: platform-connectors/pkg/connectors/grpcsink/grpc_sink_connector.go: GRPCSinkConnector.sendHealthEvents
// NVSentinel: platform-connectors/pkg/connectors/connector.go: bestEffort.ProcessBatch
func (w *Writer) write(ctx context.Context, e entry) {
	// A copy of the report can come between the queue and the write.
	if _, ok := w.cache.Get(e.hash); ok {
		w.counts[cached].Add(1)
		return
	}

	// The storage reads the namespace of the request from the context: none, for a cluster-scoped resource.
	writeCtx, cancel := context.WithTimeout(genericapirequest.WithNamespace(ctx, metav1.NamespaceNone), w.timeout)
	defer cancel()

	_, err := w.reports.Create(writeCtx, e.report, rest.ValidateAllObjectFunc, &metav1.CreateOptions{})

	result := outcomeOf(ctx, err)

	// A failed write and a write that the stop cut short have no final answer.
	if result != failed && result != dropped {
		w.cache.Add(e.hash, struct{}{})
	}

	if result == failed {
		message := err.Error()
		w.lastFailure.Store(&message)
	}

	w.counts[result].Add(1)

	klog.FromContext(ctx).V(4).Info("Wrote a report of the history", "node", e.node,
		"incidentReport", e.hash[:v1alpha1.NameLength], "outcome", outcomeNames[result], "err", err)
}

// outcomeOf returns the outcome of a write that returned err. An end of ctx during the write drops the report.
func outcomeOf(ctx context.Context, err error) outcome {
	switch {
	case err == nil:
		return created
	case apierrors.IsAlreadyExists(err):
		return heartbeat
	case apierrors.IsConflict(err):
		return collision
	case apierrors.IsInvalid(err), apierrors.IsBadRequest(err):
		return invalid
	case ctx.Err() != nil:
		return dropped
	default:
		return failed
	}
}

// summary logs the counts since the last summary at the level 2, and sets them to zero. It logs nothing when no report
// came. A failed write has no log line of its own at the level 2, so the log stays small when the storage is down.
func (w *Writer) summary(ctx context.Context) {
	values := make([]any, 0, 2*outcomes+2)
	total := int64(0)

	for o := range outcomes {
		count := w.counts[o].Swap(0)
		total += count
		values = append(values, outcomeNames[o], count)
	}

	if total == 0 {
		return
	}

	if lastFailure := w.lastFailure.Swap(nil); lastFailure != nil {
		values = append(values, "lastFailure", *lastFailure)
	}

	klog.FromContext(ctx).V(2).Info("Wrote the history", values...)
}

// stop drops the reports in the queues, logs their count, and logs the last summary. Enqueue drops each later report.
// NVSentinel: platform-connectors/pkg/connectors/grpcsink/grpc_sink_connector.go: GRPCSinkConnector.FetchAndProcessHealthMetric
func (w *Writer) stop(ctx context.Context) {
	w.mu.Lock()
	w.stopped = true
	w.mu.Unlock()

	left := 0

	for _, queue := range w.queues {
		left += len(queue)

		for len(queue) > 0 {
			<-queue
		}
	}

	w.counts[dropped].Add(int64(left))
	klog.FromContext(ctx).Info("Stopped the history: dropped the reports in its queue", "dropped", left)
	w.summary(ctx)
}
