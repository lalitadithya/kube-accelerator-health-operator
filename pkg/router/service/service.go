// Package service implements the gRPC services of the router. The incident
// service is the request handler of the deployment platform connector of
// NVSentinel: it writes the incidents of a batch to the Incidents of their
// nodes, and replies once they are written.
package service

import (
	"context"
	"maps"
	"slices"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// IncidentService serves the IncidentServiceV1 gRPC API.
type IncidentService struct {
	incidentv1.UnimplementedIncidentServiceV1Server

	client client.Client
}

// NewIncidentService returns an IncidentService that writes the Incidents with
// c.
func NewIncidentService(c client.Client) *IncidentService {
	return &IncidentService{client: c}
}

// Report writes the incidents of one batch to the Incidents of their nodes, and
// replies once they are written. Only node faults are supported yet: a batch
// with an incident that is not about a node is rejected whole. When a write
// fails, the reply is Unavailable, and the caller sends the batch again:
// writing an incident again does not change the Incident.
func (s *IncidentService) Report(ctx context.Context, incidents *incidentv1.Incidents) (*emptypb.Empty, error) {
	logger := klog.FromContext(ctx)
	logger.V(4).Info("Incidents received", "count", len(incidents.GetIncidents()))

	nodes, err := byNode(incidents.GetIncidents())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	// Write in the order of the nodes, so that a batch sent again takes the
	// same path.
	for _, node := range slices.Sorted(maps.Keys(nodes)) {
		if err := s.write(ctx, node, nodes[node]); err != nil {
			if ctx.Err() != nil {
				return nil, status.FromContextError(ctx.Err()).Err()
			}

			logger.Error(err, "Batch not acknowledged", "node", node)

			return nil, status.Errorf(codes.Unavailable, "failed to write the Incident of node %s: %v", node, err)
		}
	}

	return &emptypb.Empty{}, nil
}

// write applies the incidents of a node to its Incident, which is named after
// the node: it creates the Incident, or updates its spec. A conflict with
// another write reads the Incident again and applies the incidents again.
// Incidents that change nothing write nothing, so recoveries create no
// Incident.
func (s *IncidentService) write(ctx context.Context, node string, incidents []*incidentv1.Incident) error {
	logger := klog.FromContext(ctx)

	return retry.OnError(retry.DefaultRetry, func(err error) bool {
		return apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err)
	}, func() error {
		incident := &v1alpha1.Incident{}

		err := s.client.Get(ctx, client.ObjectKey{Name: node}, incident)
		if apierrors.IsNotFound(err) {
			incident = &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: node}}
			if !apply(&incident.Spec, node, incidents) {
				return nil
			}

			if err := s.client.Create(ctx, incident); err != nil {
				return err
			}

			logger.V(2).Info("Created Incident", "incident", node, "entries", summary(&incident.Spec))

			return nil
		}

		if err != nil {
			return err
		}

		if !apply(&incident.Spec, node, incidents) {
			return nil
		}

		if err := s.client.Update(ctx, incident); err != nil {
			return err
		}

		logger.V(2).Info("Updated Incident", "incident", node, "entries", summary(&incident.Spec))

		return nil
	})
}
