// Package history sends the incidents that the router accepts to the
// apiserver, as IncidentReports: the history of the incidents. The history is
// best effort, so it never delays or changes the reply of the router. The
// router queues the reports, and a few workers send them later. The router
// drops a report that finds the queue full, and it does not try a failed send
// again.
package history

import (
	"context"
	"fmt"
	"hash/fnv"
	"sync"
	"sync/atomic"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/util/cache"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver"
	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver/validation"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/convert"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// cacheTTL is the time for which the cache keeps the hash of a report that
// the apiserver has. A copy of the report after that time goes to the apiserver
// again, which replies AlreadyExists. Thus the apiserver gets the reports of
// open failures again after a restart empties its store, or after it deletes
// old reports. A hit does not make the time longer.
const cacheTTL = 10 * time.Minute

// summaryInterval is the time between two summaries of the counts in the log.
const summaryInterval = time.Minute

// Options are the options of a Sender. The flags of the router set them.
type Options struct {
	// QPS and Burst limit the requests of the client of the Sender.
	QPS   float32
	Burst int

	// QueueSize is the number of reports that wait for a send. Each worker
	// has an equal part of the queue. It is at least Workers.
	QueueSize int

	// Workers is the number of workers that send the reports. Each worker
	// sends one report at a time. It is at least 1.
	Workers int

	// Timeout is the longest time of one send, with the wait for the QPS
	// limit.
	Timeout time.Duration

	// CacheSize is the number of hashes of reports that the cache keeps. It
	// is at least 1. When the cache is full, a new hash removes the hash that
	// had no hit for the longest time.
	CacheSize int
}

// outcome is the outcome of a report. The Sender counts the outcomes.
type outcome int

// The outcomes of a report.
const (
	// sent is a report that the apiserver created.
	sent outcome = iota
	// heartbeat is a report that the apiserver has: AlreadyExists.
	heartbeat
	// collision is a report with the name of another report: Conflict.
	collision
	// cached is a report that the replica sent recently. It is not sent
	// again.
	cached
	// dropped is a report that found the queue full, or the Sender stopped.
	dropped
	// invalid is an incident with no valid report, or a report that the
	// apiserver refuses.
	invalid
	// failed is a send that failed, for example after the timeout.
	failed
	// outcomes is the number of outcomes.
	outcomes
)

// outcomeNames are the names of the outcomes in the log.
var outcomeNames = [outcomes]string{"sent", "heartbeat", "collision", "cached", "dropped", "invalid", "failed"}

// Sender queues the reports of the incidents that the router accepts, and
// sends them to the apiserver through the API server. Each worker has its own
// queue, and each node has a fixed worker. A worker sends one report at a
// time, so the apiserver gets the reports of a node in the order of the queue.
// NVSentinel: platform-connectors/pkg/connectors/grpcsink/grpc_sink_connector.go: GRPCSinkConnector
type Sender struct {
	// client creates the reports, with its own QPS and burst.
	client rest.Interface

	// timeout is the longest time of one send.
	timeout time.Duration

	// queues are the queues of the workers.
	queues []chan entry

	// cache holds the full hashes of the reports that the apiserver has.
	cache *cache.LRUExpireCache

	// mu protects stopped. A queue takes a report under the read lock, so no
	// report enters a queue after the stop.
	mu      sync.RWMutex
	stopped bool

	// counts are the counts of the outcomes since the last summary.
	counts [outcomes]atomic.Int64

	// lastFailure is the error of the last failed send since the last
	// summary.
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

// NewSender returns a Sender that creates the reports through the API server
// of config. The Sender has a client of its own, with the QPS and the burst of
// opts. Thus the history never uses the budget of the client of the
// Incidents.
func NewSender(config *rest.Config, opts Options) (*Sender, error) {
	if opts.Workers < 1 || opts.QueueSize < opts.Workers || opts.CacheSize < 1 {
		return nil, fmt.Errorf("the history needs at least one worker, a queue size of at least the number of "+
			"workers, and a cache size of at least 1, got %+v", opts)
	}

	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("failed to add the API of the apiserver to the scheme: %w", err)
	}

	config = rest.CopyConfig(config)
	config.QPS = opts.QPS
	config.Burst = opts.Burst
	// A rate limiter of the copied configuration would also limit the client
	// of the Incidents.
	config.RateLimiter = nil
	config.APIPath = "/apis"
	config.GroupVersion = &v1alpha1.SchemeGroupVersion
	config.NegotiatedSerializer = serializer.NewCodecFactory(scheme).WithoutConversion()

	client, err := rest.RESTClientFor(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create the client of the apiserver: %w", err)
	}

	queues := make([]chan entry, opts.Workers)
	for i := range queues {
		queues[i] = make(chan entry, opts.QueueSize/opts.Workers)
	}

	return &Sender{
		client:          client,
		timeout:         opts.Timeout,
		queues:          queues,
		cache:           cache.NewLRUExpireCache(opts.CacheSize),
		summaryInterval: summaryInterval,
	}, nil
}

// Enqueue converts the incidents of a node to reports, and queues each report
// that the replica did not send recently. The reports keep the order of the
// incidents. Enqueue never blocks and never fails: it drops a report that
// finds the queue of its worker full, and it skips an invalid report.
func (s *Sender) Enqueue(ctx context.Context, node string, incidents []*incidentv1.Incident) {
	logger := klog.FromContext(ctx)
	queue := s.queues[s.worker(node)]

	for _, incident := range incidents {
		e, err := newEntry(node, incident)
		if err != nil {
			s.counts[invalid].Add(1)
			logger.V(4).Info("Skipped an invalid report of the history", "node", node, "err", err)

			continue
		}

		if _, ok := s.cache.Get(e.hash); ok {
			s.counts[cached].Add(1)
			continue
		}

		if !s.add(queue, e) {
			s.counts[dropped].Add(1)
			logger.V(4).Info("Dropped a report of the history: the queue is full, or the history stopped",
				"node", node, "incidentReport", e.hash[:v1alpha1.NameLength])
		}
	}
}

// newEntry converts an incident to a report, and checks it with the
// validation of the apiserver. It also computes the hash that names the report.
func newEntry(node string, incident *incidentv1.Incident) (entry, error) {
	spec, err := convert.IncidentReportSpec(incident)
	if err != nil {
		return entry{}, err
	}

	report := &v1alpha1.IncidentReport{Spec: spec}

	// The validation of the apiserver reads the internal version.
	internal := &apiserver.IncidentReport{}
	if err := v1alpha1.Convert_v1alpha1_IncidentReport_To_apiserver_IncidentReport(report, internal, nil); err != nil {
		return entry{}, err
	}

	if errs := validation.ValidateIncidentReport(internal); len(errs) > 0 {
		return entry{}, errs.ToAggregate()
	}

	hash, err := v1alpha1.Hash(&spec)
	if err != nil {
		return entry{}, err
	}

	return entry{node: node, hash: hash, report: report}, nil
}

// worker returns the worker of the node: a hash of its name. The hash keeps
// 31 bits, so it is a positive int on each platform.
func (s *Sender) worker(node string) int {
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(node)) // A write to a hash never fails.

	return int(hash.Sum32()>>1) % len(s.queues)
}

// add adds e to queue, unless the queue is full or the Sender stopped. It
// never blocks.
// Kubernetes: staging/src/k8s.io/apiserver/plugin/pkg/audit/buffered/buffered.go: bufferedBackend.ProcessEvents
func (s *Sender) add(queue chan<- entry, e entry) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.stopped {
		return false
	}

	select {
	case queue <- e:
		return true
	default:
		return false
	}
}

// Run runs the workers until ctx ends, and logs a summary of the counts at the
// level 2 each minute. At the end, it cancels the sends of the workers, drops
// the reports in the queues, and logs their count. The router ends ctx after
// its gRPC server stops, so no request queues a report after Run.
func (s *Sender) Run(ctx context.Context) error {
	var wg sync.WaitGroup

	for _, queue := range s.queues {
		wg.Go(func() { s.work(ctx, queue) })
	}

	ticker := time.NewTicker(s.summaryInterval)
	defer ticker.Stop()

	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case <-ticker.C:
			s.summary(ctx)
		}
	}

	wg.Wait()
	s.stop(ctx)

	return nil
}

// work sends the reports of a queue, one at a time, until ctx ends.
// NVSentinel: platform-connectors/pkg/connectors/grpcsink/grpc_sink_connector.go: GRPCSinkConnector.FetchAndProcessHealthMetric
func (s *Sender) work(ctx context.Context, queue <-chan entry) {
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case e := <-queue:
			s.send(ctx, e)
		}
	}
}

// send creates the report in the apiserver, and counts the outcome. The cache
// keeps the hash of each report with a final answer, so that its copies cost
// no request. AlreadyExists and Conflict are such answers, not errors. The
// Sender does not try a failed send again: a later copy of the report can
// succeed.
// NVSentinel: platform-connectors/pkg/connectors/grpcsink/grpc_sink_connector.go: GRPCSinkConnector.sendHealthEvents
// NVSentinel: platform-connectors/pkg/connectors/connector.go: bestEffort.ProcessBatch
func (s *Sender) send(ctx context.Context, e entry) {
	// A copy of the report can come between the queue and the send.
	if _, ok := s.cache.Get(e.hash); ok {
		s.counts[cached].Add(1)
		return
	}

	sendCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	// client-go sends a request again after some replies, such as 429 with
	// Retry-After. The history sends a report once.
	err := s.client.Post().Resource("incidentreports").Body(e.report).MaxRetries(0).Do(sendCtx).Error()

	result := outcomeOf(ctx, err)

	// A failed send and a send that the stop cut short have no final answer.
	if result != failed && result != dropped {
		s.cache.Add(e.hash, struct{}{}, cacheTTL)
	}

	if result == failed {
		message := err.Error()
		s.lastFailure.Store(&message)
	}

	s.counts[result].Add(1)

	klog.FromContext(ctx).V(4).Info("Sent a report of the history to the apiserver", "node", e.node,
		"incidentReport", e.hash[:v1alpha1.NameLength], "outcome", outcomeNames[result], "err", err)
}

// outcomeOf returns the outcome of a send that returned err. An end of ctx
// during the send drops the report.
func outcomeOf(ctx context.Context, err error) outcome {
	switch {
	case err == nil:
		return sent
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

// summary logs the counts since the last summary at the level 2, and sets them
// to zero. It logs nothing when no report came. A failed send has no log line
// of its own at the level 2, so the log stays small when the apiserver is down.
func (s *Sender) summary(ctx context.Context) {
	values := make([]any, 0, 2*outcomes+2)
	total := int64(0)

	for o := range outcomes {
		count := s.counts[o].Swap(0)
		total += count
		values = append(values, outcomeNames[o], count)
	}

	if total == 0 {
		return
	}

	if lastFailure := s.lastFailure.Swap(nil); lastFailure != nil {
		values = append(values, "lastFailure", *lastFailure)
	}

	klog.FromContext(ctx).V(2).Info("Sent the history to the apiserver", values...)
}

// stop drops the reports in the queues, logs their count, and logs the last
// summary. Enqueue drops each later report.
// NVSentinel: platform-connectors/pkg/connectors/grpcsink/grpc_sink_connector.go: GRPCSinkConnector.FetchAndProcessHealthMetric
func (s *Sender) stop(ctx context.Context) {
	s.mu.Lock()
	s.stopped = true
	s.mu.Unlock()

	left := 0

	for _, queue := range s.queues {
		left += len(queue)

		for len(queue) > 0 {
			<-queue
		}
	}

	s.counts[dropped].Add(int64(left))
	klog.FromContext(ctx).Info("Stopped the history: dropped the reports in its queue", "dropped", left)
	s.summary(ctx)
}
