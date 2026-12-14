// Package service implements the gRPC services of the router. The incident
// service is the request handler of the deployment platform connector of
// NVSentinel. For now it writes each batch of incidents to stdout.
package service

import (
	"context"
	"fmt"
	"os"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/types/known/emptypb"
	// The measurements of an incident are Any values. protojson writes an Any
	// only when its type is linked into the binary, so link the well-known
	// types that a plugin is most likely to send.
	_ "google.golang.org/protobuf/types/known/durationpb"
	_ "google.golang.org/protobuf/types/known/structpb"
	_ "google.golang.org/protobuf/types/known/wrapperspb"
	"k8s.io/klog/v2"

	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

var (
	// EmitDefaultValues writes the fields that hold the zero value. The zero
	// values of the enums are meaningful (CRITICAL, DEVICE), and the batch is
	// written as the router reads it.
	jsonOptions = protojson.MarshalOptions{Multiline: true, Indent: "  ", EmitDefaultValues: true}
	textOptions = prototext.MarshalOptions{Multiline: true, Indent: "  "}
)

// IncidentService serves the IncidentServiceV1 gRPC API.
type IncidentService struct {
	incidentv1.UnimplementedIncidentServiceV1Server

	// mu keeps the batches of concurrent requests whole on stdout.
	mu sync.Mutex
}

// NewIncidentService returns an IncidentService.
func NewIncidentService() *IncidentService {
	return &IncidentService{}
}

// Report receives one batch of incidents and writes it to stdout, one JSON
// document for each batch.
func (s *IncidentService) Report(ctx context.Context, incidents *incidentv1.Incidents) (*emptypb.Empty, error) {
	logger := klog.FromContext(ctx)
	logger.V(4).Info("Incidents received", "count", len(incidents.GetIncidents()))

	// A measurement whose type is not linked into the binary has no JSON form,
	// so such a batch is written in the protobuf text format, which keeps the
	// type URL and the bytes of the value.
	document, err := jsonOptions.Marshal(incidents)
	if err != nil {
		logger.V(2).Info("Writing the batch in the protobuf text format, because it has no JSON form", "err", err)
		document = []byte(textOptions.Format(incidents))
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, err := fmt.Fprintln(os.Stdout, string(document)); err != nil {
		return nil, status.Errorf(codes.Unavailable, "failed to write the batch: %v", err)
	}

	return &emptypb.Empty{}, nil
}
