// Package incidentservice is the IncidentServiceV1 gRPC API of the apiserver. It
// ports the request handler of the deployment platform connector of
// NVSentinel. It writes the incidents of a batch to the Incidents of their
// nodes, and replies after the writes. It also queues the incidents for the
// history of the incidents.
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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/history"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// FieldManager is the field manager of the writes of the Incidents: the name of the service, as each controller uses
// its name.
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

	// client writes the Incidents with the field manager FieldManager.
	client client.Client

	// history writes the incidents as IncidentReports. It is nil when the
	// history is off.
	history *history.Writer
}

// NewIncidentService returns an IncidentService that writes the Incidents
// with c, and queues the incidents for the history h. A nil h writes no
// history.
func NewIncidentService(c client.Client, h *history.Writer) *IncidentService {
	return &IncidentService{client: client.WithFieldOwner(c, FieldManager), history: h}
}

// Report writes the incidents of one batch to the Incidents of their nodes,
// and replies after the writes. It accepts only the faults of nodes and of
// devices. Any other incident makes the reply InvalidArgument for the full
// batch. When a write fails, the reply is Unavailable, and the plugin sends the
// batch again. A second write of an incident does not change the Incident.
//
// After the write of the Incident of a node, also a write that changes
// nothing, Report queues the incidents of the node for the history. The queue
// never blocks, so the history does not change the reply or its time. The
// incidents of a node with a failed write go to the history when the plugin
// sends the batch again.
// NVSentinel: platform-connectors/pkg/server/platform_connector_server.go: PlatformConnectorServer.handle
// NVSentinel: platform-connectors/pkg/server/platform_connector_server.go: batchFailure
func (s *IncidentService) Report(ctx context.Context, incidents *incidentv1.Incidents) (*emptypb.Empty, error) {
	logger := klog.FromContext(ctx)
	logger.V(4).Info("Incidents received", "count", len(incidents.GetIncidents()))

	nodes, err := byNode(incidents.GetIncidents())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	// The writes follow the order of the node names, so that a batch that
	// comes again takes the same path.
	for _, node := range slices.Sorted(maps.Keys(nodes)) {
		if err := s.write(ctx, node, nodes[node]); err != nil {
			if ctx.Err() != nil {
				return nil, status.FromContextError(ctx.Err()).Err()
			}

			logger.Error(err, "Batch not acknowledged", "node", node)

			return nil, status.Errorf(codes.Unavailable, "failed to write the Incident of node %s: %v", node, err)
		}

		if s.history != nil {
			s.history.Enqueue(ctx, node, nodes[node])
		}
	}

	return &emptypb.Empty{}, nil
}

// write applies the incidents of a node to the Incident with the name of the
// node. It creates the Incident, or updates its spec. After a conflict with
// another write, such as the write of another replica, it reads the Incident
// again and applies the incidents again. Incidents that change nothing write
// nothing and read no Node, so a recovery creates no Incident.
//
// A write reads the UID of the Node first. A new Incident gets it, and so
// does an Incident with no UID. The write fails for a Node that does not
// exist, and for an Incident of an earlier Node with the same name. It also
// fails when the batch opens a failure in a deleted Incident.
func (s *IncidentService) write(ctx context.Context, node string, incidents []*incidentv1.Incident) error {
	return retry.OnError(retry.DefaultRetry, func(err error) bool {
		return apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err)
	}, func() error {
		incident := &v1alpha1.Incident{}

		err := s.client.Get(ctx, client.ObjectKey{Name: node}, incident)
		if apierrors.IsNotFound(err) {
			return s.create(ctx, node, incidents)
		}

		if err != nil {
			return err
		}

		// A deleted Incident waits for its finalizers. A batch that opens a failure needs a new Incident, so the
		// batch applies to an empty spec.
		if incident.DeletionTimestamp != nil {
			if !apply(&v1alpha1.IncidentSpec{}, node, incidents) {
				return nil
			}

			return ErrDeleted
		}

		if !apply(&incident.Spec, node, incidents) {
			return nil
		}

		if err := s.checkNode(ctx, incident); err != nil {
			return err
		}

		if err := s.client.Update(ctx, incident); err != nil {
			return err
		}

		klog.FromContext(ctx).V(2).Info("Updated Incident", "incident", node, "entries", summary(&incident.Spec))

		return nil
	})
}

// create creates the Incident of the node with the incidents and the UID of the Node. Incidents that open no failure
// create no Incident and read no Node.
func (s *IncidentService) create(ctx context.Context, node string, incidents []*incidentv1.Incident) error {
	incident := &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: node}}
	if !apply(&incident.Spec, node, incidents) {
		return nil
	}

	var err error
	if incident.Spec.NodeUID, err = s.nodeUID(ctx, node); err != nil {
		return err
	}

	if err := s.client.Create(ctx, incident); err != nil {
		return err
	}

	klog.FromContext(ctx).V(2).Info("Created Incident", "incident", node, "entries", summary(&incident.Spec))

	return nil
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

	err := s.client.Get(ctx, client.ObjectKey{Name: node}, metadata)
	if apierrors.IsNotFound(err) {
		return "", ErrNoNode
	}

	if err != nil {
		return "", fmt.Errorf("failed to read the Node: %w", err)
	}

	return metadata.UID, nil
}
