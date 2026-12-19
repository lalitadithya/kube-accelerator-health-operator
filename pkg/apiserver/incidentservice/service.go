// Package incidentservice is the IncidentServiceV1 gRPC API of the apiserver. It
// ports the request handler of the deployment platform connector of
// NVSentinel. It writes the incidents of a batch to the Incidents of their
// nodes, and replies after the writes. With the history on, it then creates
// the IncidentReports of the nodes whose Incident changed. The interceptors of
// the gRPC server authenticate and authorize the caller, and apply the rate
// limits, before the service. The service keeps the tokens of the secondary
// limits of the impacts whose state it changes.
package incidentservice

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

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

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcauth"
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
}

// NewIncidentService returns an IncidentService that writes the Incidents with c, and reads the Nodes with nodes.
// With history, it also creates the IncidentReports with c.
func NewIncidentService(c client.Client, nodes client.Reader, history bool) *IncidentService {
	return &IncidentService{client: client.WithFieldOwner(c, FieldManager), nodes: nodes, history: history}
}

// Report writes the incidents of one batch to the Incidents of their nodes,
// and replies after the writes. It accepts only the faults of nodes and of
// devices. Any other incident makes the reply InvalidArgument for the full
// batch. When a write fails, the reply is Unavailable, and the plugin sends the
// batch again. A second write of an incident does not change the Incident.
//
// The interceptor of the secondary limits took a token for each impact of the
// batch. Report keeps the token of each impact whose state its write changed:
// it opened a resolved impact, or resolved an open impact. It gives back each
// other token, on each return path: the impacts that did not change, and all
// the impacts of a batch that fails or writes nothing. A batch that fails
// after the write of earlier nodes keeps the tokens of their changed impacts,
// because those changes took place.
//
// With the history on, Report creates the IncidentReports at the end, after
// the writes. A node gets reports when the write changed its Incident: the
// reports of its incidents, in the order of the nodes and of the batch. A
// batch that changes no Incident, such as a heartbeat, creates no report.
// When a write fails, the earlier nodes with a changed Incident get their
// reports, and then the reply is Unavailable. A resend finds those Incidents
// unchanged, so it would create no report for them. The reports do not
// change the reply: see createReports.
// NVSentinel: platform-connectors/pkg/server/platform_connector_server.go: PlatformConnectorServer.handle
// NVSentinel: platform-connectors/pkg/server/platform_connector_server.go: batchFailure
func (s *IncidentService) Report(ctx context.Context, incidents *incidentv1.Incidents) (*emptypb.Empty, error) {
	reservations := grpcratelimit.ReservationsFromContext(ctx)
	defer reservations.Settle()

	logger := klog.FromContext(ctx)
	if caller := grpcauth.CallerFromContext(ctx); caller != nil {
		logger = logger.WithValues("caller", caller.Username)
		ctx = klog.NewContext(ctx, logger)
	}

	logger.V(4).Info("Incidents received", "count", len(incidents.GetIncidents()))

	nodes, err := byNode(incidents.GetIncidents())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	var changed []string

	// The writes follow the order of the node names, so that a batch that
	// comes again takes the same path.
	for _, node := range slices.Sorted(maps.Keys(nodes)) {
		written, impacts, err := s.write(ctx, node, nodes[node])
		if err != nil {
			// An ended request can create no report.
			if ctx.Err() != nil {
				return nil, status.FromContextError(ctx.Err()).Err()
			}

			logger.Error(err, "Batch not acknowledged", "node", node)
			s.createReports(ctx, changed, nodes)

			return nil, status.Errorf(codes.Unavailable, "failed to write the Incident of node %s: %v", node, err)
		}

		if written {
			changed = append(changed, node)

			reservations.Commit(impacts...)
		}
	}

	s.createReports(ctx, changed, nodes)

	return &emptypb.Empty{}, nil
}

// write applies the incidents of a node to the Incident with the name of the
// node. It creates the Incident, or updates its spec, and reports whether it
// wrote, and the keys of the impacts whose state the write changed. After a
// conflict with another write, such as the write of another replica, it reads
// the Incident again and applies the incidents again: the result of that
// attempt counts. Incidents that change nothing write nothing and read no
// Node, so a recovery creates no Incident.
//
// A write reads the UID of the Node first. A new Incident gets it, and so
// does an Incident with no UID. The write fails for a Node that does not
// exist, and for an Incident of an earlier Node with the same name. It also
// fails when the batch opens a failure in a deleted Incident.
func (s *IncidentService) write(ctx context.Context, node string, incidents []*incidentv1.Incident) (bool,
	[]string, error) {
	var (
		written bool
		impacts []string
	)

	err := retry.OnError(retry.DefaultRetry, func(err error) bool {
		return apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err)
	}, func() error {
		var err error

		written, impacts, err = s.writeOnce(ctx, node, incidents)

		return err
	})

	return written, impacts, err
}

// writeOnce is one attempt of write. It reports whether it wrote the Incident, and the impacts whose state changed.
func (s *IncidentService) writeOnce(ctx context.Context, node string, incidents []*incidentv1.Incident) (bool,
	[]string, error) {
	incident := &v1alpha1.Incident{}

	err := s.client.Get(ctx, client.ObjectKey{Name: node}, incident)
	if apierrors.IsNotFound(err) {
		return s.create(ctx, node, incidents)
	}

	if err != nil {
		return false, nil, err
	}

	// A deleted Incident waits for its finalizers. A batch that opens a failure needs a new Incident, so the batch
	// applies to an empty spec.
	if incident.DeletionTimestamp != nil {
		if !apply(&v1alpha1.IncidentSpec{}, node, incidents) {
			return false, nil, nil
		}

		return false, nil, ErrDeleted
	}

	before := incident.Spec.DeepCopy()
	if !apply(&incident.Spec, node, incidents) {
		return false, nil, nil
	}

	if err := s.checkNode(ctx, incident); err != nil {
		return false, nil, err
	}

	if err := s.client.Update(ctx, incident); err != nil {
		return false, nil, err
	}

	klog.FromContext(ctx).V(2).Info("Updated Incident", "incident", node, "entries", summary(&incident.Spec))

	return true, changedImpacts(before, &incident.Spec, node, incidents), nil
}

// create creates the Incident of the node with the incidents and the UID of the Node. It reports whether it created
// it, and the impacts that it opened. Incidents that open no failure create no Incident and read no Node.
func (s *IncidentService) create(ctx context.Context, node string, incidents []*incidentv1.Incident) (bool, []string,
	error) {
	incident := &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: node}}
	if !apply(&incident.Spec, node, incidents) {
		return false, nil, nil
	}

	var err error
	if incident.Spec.NodeUID, err = s.nodeUID(ctx, node); err != nil {
		return false, nil, err
	}

	if err := s.client.Create(ctx, incident); err != nil {
		return false, nil, err
	}

	klog.FromContext(ctx).V(2).Info("Created Incident", "incident", node, "entries", summary(&incident.Spec))

	return true, changedImpacts(&v1alpha1.IncidentSpec{}, &incident.Spec, node, incidents), nil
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
