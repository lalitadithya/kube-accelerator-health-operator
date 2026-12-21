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
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion/validation"
	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcratelimit"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// FieldManager is the field manager of the writes of the Incidents and of the IncidentReports.
const FieldManager = "incident-service"

// The errors of a write for a node whose Incident the service cannot write: the reply is Unavailable.
var (
	// ErrNoNode means that the Node of the incidents does not exist.
	ErrNoNode = errors.New("the Node does not exist")
	// ErrEarlierNode means that the Incident of the node belongs to an earlier Node with the same name.
	// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer.go: ErrEarlierNode
	ErrEarlierNode = errors.New("the Incident belongs to an earlier Node with the same name: the TTL controller " +
		"deletes it")

	// ErrDeleted means that the batch opens a failure in a deleted Incident, which waits for its finalizers.
	ErrDeleted = errors.New("the Incident is deleted, and waits for its finalizer: a batch after the delete " +
		"creates a new Incident")
)

// ErrRefused means that the check of the service refuses the Incident after the batch: the reply is FailedPrecondition.
var ErrRefused = errors.New("the Incident refuses the batch")

// IncidentService serves the IncidentServiceV1 gRPC API.
type IncidentService struct {
	incidentv1.UnimplementedIncidentServiceV1Server

	// client reads and writes the Incidents, and creates the IncidentReports, with the field manager FieldManager.
	client client.Client

	// nodes reads the metadata of the Nodes.
	nodes client.Reader

	// history tells whether the service creates the IncidentReports.
	history bool

	// safeguards drop the incidents that the pipeline would not act on; nil drops only the INFO and dry-run incidents.
	safeguards *Safeguards

	// tracer starts the span of each write of an Incident (see traced).
	tracer trace.Tracer
}

// NewIncidentService returns an IncidentService that writes with c, reads the Nodes with nodes, and has the safeguards.
func NewIncidentService(c client.Client, nodes client.Reader, history bool, safeguards *Safeguards,
	options ...Option) *IncidentService {
	RegisterMetrics()

	s := &IncidentService{client: client.WithFieldOwner(c, FieldManager), nodes: nodes, history: history,
		safeguards: safeguards, tracer: noTracer}

	for _, option := range options {
		option(s)
	}

	return s
}

// Report writes the incidents of a batch on the incident path, and creates their IncidentReports on the report path.
// NVSentinel: platform-connectors/pkg/server/platform_connector_server.go: PlatformConnectorServer.handle
// NVSentinel: platform-connectors/pkg/server/platform_connector_server.go: batchFailure
func (s *IncidentService) Report(ctx context.Context, incidents *incidentv1.Incidents) (*emptypb.Empty, error) {
	reservations := grpcratelimit.ReservationsFromContext(ctx)
	defer reservations.Settle()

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

// incidentResult is the result of the incident path.
type incidentResult struct {
	// written is the number of the Incidents that the path wrote.
	written int
	// err is the error of the reply.
	err error
}

// writeIncidents is the incident path: it writes the incidents of each node, and counts the written Incidents.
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
			if errors.Is(err, ErrRuleEvaluation) || errors.Is(err, ErrRefused) {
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

// write applies the incidents of a node to the Incident with the name of the node, again after a conflict.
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

	if err := s.checkWrite(ctx, node, incident, before); err != nil {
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

// create creates the Incident of the node with the incidents that the safeguards keep, and the nodeMeta of the Node.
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

	uid, err := s.nodeUID(ctx, node)
	if err != nil {
		return result, err
	}

	incident.Spec.NodeMeta = &v1alpha1.NodeMeta{Name: node, UID: uid}

	if errs := validation.ValidateIncidentSpec(&incident.Spec, nil, validation.APIServer); len(errs) > 0 {
		return result, fmt.Errorf("%w: %w", ErrRefused, errs.ToAggregate())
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

// checkWrite checks the Incident after the batch, before the write: the UID of its Node, and the check of its spec.
func (s *IncidentService) checkWrite(ctx context.Context, node string, incident *v1alpha1.Incident,
	before *v1alpha1.IncidentSpec) error {
	if err := s.checkNode(ctx, node, incident); err != nil {
		return err
	}

	if errs := validation.ValidateIncidentSpec(&incident.Spec, before, validation.APIServer); len(errs) > 0 {
		return fmt.Errorf("%w: %w", ErrRefused, errs.ToAggregate())
	}

	return nil
}

// checkNode sets the nodeMeta of an Incident with none, or returns ErrEarlierNode when the Node has another UID.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer.go: Writer.checkNode
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer.go: ownerError
func (s *IncidentService) checkNode(ctx context.Context, node string, incident *v1alpha1.Incident) error {
	uid, err := s.nodeUID(ctx, node)
	if err != nil {
		return err
	}

	switch {
	case incident.Spec.NodeMeta == nil:
		incident.Spec.NodeMeta = &v1alpha1.NodeMeta{Name: node, UID: uid}
	case incident.Spec.NodeMeta.UID != uid:
		return fmt.Errorf("the Incident has the UID %s, and the Node has the UID %s: %w", incident.Spec.NodeMeta.UID,
			uid, ErrEarlierNode)
	}

	return nil
}

// nodeUID returns the UID of the Node from a read of its metadata only, or ErrNoNode when the Node does not exist.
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
