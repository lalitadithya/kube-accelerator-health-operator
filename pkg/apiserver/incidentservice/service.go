// Package incidentservice is the IncidentServiceV1 gRPC API of the apiserver. It
// ports the request handler of the deployment platform connector of
// NVSentinel. A batch takes two paths at the same time. The incident path
// writes the incidents to the Incidents of their nodes, except the incidents
// that the safeguards drop, and gives the reply. With the history on, the
// report path creates an IncidentReport for each incident of the batch. The
// interceptors of the gRPC server authenticate and authorize the caller, and
// apply the rate limits, before the service.
package incidentservice

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcratelimit"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// FieldManager is the field manager of the writes of the Incidents and of the IncidentReports: the name of the
// service, as each controller uses its name.
const FieldManager = "incident-service"

// The errors of a write for a node whose Incident the service cannot write. The reply is Unavailable, and the plugin
// sends the batch again.
var (
	// ErrNoNode means that the Node of the incidents does not exist. The service writes no Incident for it.
	ErrNoNode = errors.New("the Node does not exist")

	// ErrEarlierNode means that the Incident of the node belongs to an earlier Node with the same name. The TTL
	// controller deletes such an Incident. The next batch after the delete creates a new Incident.
	// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer.go: ErrEarlierNode
	ErrEarlierNode = errors.New("the Incident belongs to an earlier Node with the same name: the TTL controller " +
		"deletes it")

	// ErrDeleted means that someone deleted the Incident of the node, and the batch opens a failure. The Incident
	// waits for the finalizers of the quarantine stage and of the node condition controller. The failure would go with
	// the Incident, so the service does not write it. The next batch after the delete creates a new Incident.
	ErrDeleted = errors.New("the Incident is deleted, and waits for its finalizer: a batch after the delete " +
		"creates a new Incident")
)

// IncidentService serves the IncidentServiceV1 gRPC API.
type IncidentService struct {
	incidentv1.UnimplementedIncidentServiceV1Server

	// client reads and writes the Incidents, and creates the IncidentReports, with the field manager FieldManager.
	client client.Client

	// nodes reads the metadata of the Nodes.
	nodes client.Reader

	// history creates the IncidentReports.
	history bool

	// safeguards drop the incidents that the pipeline would not act on. Nil drops only the INFO and the dry-run
	// incidents.
	safeguards *Safeguards

	// clock gives the lastTransitionTime of an entry whose status a write changes.
	clock clock.PassiveClock

	// tracer starts the span of each write of an Incident (see traced).
	tracer trace.Tracer
}

// NewIncidentService returns an IncidentService that writes the Incidents with c, and reads the Nodes with nodes.
// With history, it also creates the IncidentReports with c. The safeguards drop incidents in the writes; nil drops
// only the INFO and the dry-run incidents.
func NewIncidentService(c client.Client, nodes client.Reader, history bool, safeguards *Safeguards,
	options ...Option) *IncidentService {
	RegisterMetrics()

	s := &IncidentService{client: client.WithFieldOwner(c, FieldManager), nodes: nodes, history: history,
		safeguards: safeguards, clock: clock.RealClock{}, tracer: noTracer}

	for _, option := range options {
		option(s)
	}

	return s
}

// Report takes a batch of incidents on two paths, each in its own goroutine
// with its own context from the request. It accepts only the faults of nodes
// and of devices. Any other incident makes the reply InvalidArgument for the
// full batch, before the paths start.
//
//   - The report path creates an IncidentReport for each incident of the
//     batch, in the order of the batch, with the history on (see
//     createReports). Also a dropped incident and an incident that changes no
//     Incident get a report. An identical resend has the same report names, so
//     it adds no report.
//   - The incident path writes the incidents to the Incidents of their
//     nodes, except the incidents that the safeguards drop (see
//     writeIncidents). Its result is the reply.
//
// When the incident path wrote at least one Incident, Report stops the report
// path if it still runs, and replies at once. Thus a report can be lost, and
// the metric of the lost reports counts it. When the incident path wrote no
// Incident, Report waits for the report path before it replies: a dropped or
// an unchanged incident always gets its report. A resend then also creates a
// report that a cancel stopped before.
//
// The interceptor of the secondary limits took a token for each impact of the
// batch. Report keeps the token of each impact whose state its write changed:
// it opened a resolved impact, or resolved an open impact. It gives back each
// other token, on each return path: the impacts that did not change, the
// dropped incidents, and all the impacts of a batch that fails or writes
// nothing. A batch that fails after the write of earlier nodes keeps the
// tokens of their changed impacts, because those changes took place.
// NVSentinel: platform-connectors/pkg/server/platform_connector_server.go: PlatformConnectorServer.handle
// NVSentinel: platform-connectors/pkg/server/platform_connector_server.go: batchFailure
func (s *IncidentService) Report(ctx context.Context, incidents *incidentv1.Incidents) (*emptypb.Empty, error) {
	reservations := grpcratelimit.ReservationsFromContext(ctx)
	defer reservations.Settle()

	// The authentication put the caller into the logger of ctx.
	klog.FromContext(ctx).V(4).Info("Incidents received", "count", len(incidents.GetIncidents()))

	nodes, err := byNode(incidents.GetIncidents())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	countReceived(incidents.GetIncidents())

	reportCtx, cancelReports := context.WithCancel(ctx)
	defer cancelReports()

	reportsDone := make(chan struct{})
	reports := s.reportsOf(ctx, incidents.GetIncidents())

	go func() {
		defer close(reportsDone)

		s.createReports(reportCtx, reports)
	}()

	incidentCtx, cancelIncidents := context.WithCancel(ctx)
	defer cancelIncidents()

	result := make(chan incidentResult, 1)

	go func() {
		written, err := s.writeIncidents(incidentCtx, nodes, reservations)
		result <- incidentResult{written: written, err: err}
	}()

	r := <-result
	if r.written == 0 {
		<-reportsDone
	}

	if r.err != nil {
		return nil, r.err
	}

	return &emptypb.Empty{}, nil
}

// incidentResult is the result of the incident path: the number of the Incidents that it wrote, and the error of the
// reply.
type incidentResult struct {
	written int
	err     error
}

// writeIncidents is the incident path. It writes the incidents to the Incidents of their nodes, and counts the
// incidents that the safeguards drop in the writes. The writes follow the order of the node names, so that a batch
// that comes again takes the same path. It commits the tokens of the impacts whose state a write changed.
//
// When a write fails, it returns Unavailable, and the plugin sends the batch again. A second write of an incident does
// not change the Incident. A rule that fails to evaluate gives FailedPrecondition (see ErrRuleEvaluation). It returns
// the number of the Incidents that it wrote, also with an error: the writes of the nodes before the failed write
// stand.
func (s *IncidentService) writeIncidents(ctx context.Context, nodes map[string][]*incidentv1.Incident,
	reservations *grpcratelimit.Reservations) (int, error) {
	written := 0

	for _, node := range slices.Sorted(maps.Keys(nodes)) {
		result, err := s.write(ctx, node, nodes[node])
		recordDrops(ctx, node, result.dropped)
		incidentWrites.WithLabelValues(writeResult(result, err)).Inc()

		if err != nil {
			if ctx.Err() != nil {
				return written, status.FromContextError(ctx.Err()).Err()
			}

			klog.FromContext(ctx).Error(err, "Batch not acknowledged", "node", node)

			code := codes.Unavailable
			if errors.Is(err, ErrRuleEvaluation) {
				code = codes.FailedPrecondition
			}

			return written, status.Errorf(code, "failed to write the Incident of node %s: %v", node, err)
		}

		if result.written {
			written++

			reservations.Commit(result.impacts...)
			impactChanges.Add(float64(len(result.impacts)))
		}
	}

	return written, nil
}

// nodeWrite is the result of the write of the incidents of a node.
type nodeWrite struct {
	// written tells whether the write created or updated the Incident of the node, and created whether it created it.
	written, created bool
	// impacts are the keys of the impacts whose state the write changed.
	impacts []string
	// dropped are the incidents that the safeguards dropped.
	dropped []droppedIncident
}

// write applies the incidents of a node to the Incident with the name of the
// node. It creates the Incident, or updates its spec. The safeguards decide
// after the read of the Incident, and the dropped incidents do not apply.
// After a conflict with another write, such as the write of another replica,
// it reads the Incident again and decides and applies again: the result of
// that attempt counts. Incidents that change nothing write nothing and read no
// Node, so a recovery creates no Incident.
//
// A write reads the UID of the Node first. A new Incident gets it, and so
// does an Incident with no UID. The write fails for a Node that does not
// exist, and for an Incident of an earlier Node with the same name. It also
// fails when the batch opens a failure in a deleted Incident.
func (s *IncidentService) write(ctx context.Context, node string, incidents []*incidentv1.Incident) (nodeWrite,
	error) {
	var result nodeWrite

	err := retry.OnError(retry.DefaultRetry, func(err error) bool {
		return apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err)
	}, func() error {
		var err error

		result, err = s.writeOnce(ctx, node, incidents)

		return err
	})

	return result, err
}

// writeOnce is one attempt of write.
func (s *IncidentService) writeOnce(ctx context.Context, node string, incidents []*incidentv1.Incident) (nodeWrite,
	error) {
	incident := &v1alpha1.Incident{}

	err := s.client.Get(ctx, client.ObjectKey{Name: node}, incident)
	if apierrors.IsNotFound(err) {
		return s.create(ctx, node, incidents)
	}

	if err != nil {
		return nodeWrite{}, err
	}

	// A deleted Incident waits for its finalizers. A batch that opens a failure needs a new Incident, so the batch
	// applies to an empty spec.
	if incident.DeletionTimestamp != nil {
		kept, dropped, err := s.safeguards.keep(node, &v1alpha1.IncidentSpec{}, incidents)
		if err != nil || !apply(&v1alpha1.IncidentSpec{}, node, kept) {
			return nodeWrite{dropped: dropped}, err
		}

		return nodeWrite{dropped: dropped}, ErrDeleted
	}

	kept, dropped, err := s.safeguards.keep(node, &incident.Spec, incidents)
	result := nodeWrite{dropped: dropped}

	if err != nil {
		return result, err
	}

	before := incident.Spec.DeepCopy()
	if !apply(&incident.Spec, node, kept) {
		return result, nil
	}

	stampTransitions(before, &incident.Spec, metav1.NewTime(s.clock.Now()))

	if err := s.checkNode(ctx, incident); err != nil {
		return result, err
	}

	impacts := changedImpacts(before, &incident.Spec, node, kept)
	change := writeChange{kept: len(kept), dropped: len(dropped), impacts: len(impacts)}

	if err := s.traced(ctx, incident, change, func(ctx context.Context) error {
		return s.client.Update(ctx, incident)
	}); err != nil {
		return result, err
	}

	klog.FromContext(ctx).V(2).Info("Updated Incident", "incident", node, "entries", summary(&incident.Spec))

	result.written, result.impacts = true, impacts

	return result, nil
}

// create creates the Incident of the node with the incidents that the safeguards keep, and the UID of the Node.
// Incidents that open no failure create no Incident and read no Node.
func (s *IncidentService) create(ctx context.Context, node string, incidents []*incidentv1.Incident) (nodeWrite,
	error) {
	kept, dropped, err := s.safeguards.keep(node, &v1alpha1.IncidentSpec{}, incidents)
	result := nodeWrite{dropped: dropped}

	if err != nil {
		return result, err
	}

	incident := &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: node}}
	if !apply(&incident.Spec, node, kept) {
		return result, nil
	}

	stampTransitions(&v1alpha1.IncidentSpec{}, &incident.Spec, metav1.NewTime(s.clock.Now()))

	if incident.Spec.NodeUID, err = s.nodeUID(ctx, node); err != nil {
		return result, err
	}

	impacts := changedImpacts(&v1alpha1.IncidentSpec{}, &incident.Spec, node, kept)
	change := writeChange{created: true, kept: len(kept), dropped: len(dropped), impacts: len(impacts)}

	if err := s.traced(ctx, incident, change, func(ctx context.Context) error {
		return s.client.Create(ctx, incident)
	}); err != nil {
		return result, err
	}

	klog.FromContext(ctx).V(2).Info("Created Incident", "incident", node, "entries", summary(&incident.Spec))

	result.written, result.created, result.impacts = true, true, impacts

	return result, nil
}

// checkNode reads the UID of the Node of the Incident before an update. It sets the UID in an Incident with none. It
// returns ErrEarlierNode when the Incident has the UID of another Node.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer.go: Writer.checkNode
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer.go: ownerError
func (s *IncidentService) checkNode(ctx context.Context, incident *v1alpha1.Incident) error {
	uid, err := s.nodeUID(ctx, incident.Name)
	if err != nil {
		return err
	}

	switch incident.Spec.NodeUID {
	case "":
		incident.Spec.NodeUID = uid
	case uid:
	default:
		return fmt.Errorf("the Incident has the UID %s, and the Node has the UID %s: %w", incident.Spec.NodeUID, uid,
			ErrEarlierNode)
	}

	return nil
}

// nodeUID reads the metadata of the Node from the API server, and returns the UID of the Node. It returns ErrNoNode
// when the Node does not exist. The read gets no spec and no status, so it costs little.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer.go: Writer.nodeUID
func (s *IncidentService) nodeUID(ctx context.Context, node string) (types.UID, error) {
	metadata := &metav1.PartialObjectMetadata{}
	metadata.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Node"))

	err := s.nodes.Get(ctx, client.ObjectKey{Name: node}, metadata)
	if apierrors.IsNotFound(err) {
		return "", ErrNoNode
	}

	if err != nil {
		return "", fmt.Errorf("failed to read the Node: %w", err)
	}

	return metadata.UID, nil
}
