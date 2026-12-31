package app

import (
	"fmt"
	"net/http"

	"k8s.io/apiserver/pkg/server/healthz"

	aggregatedapiserver "github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/server"
	incidentserver "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/server"
)

// Servers are the servers of the apiserver process: the aggregated API server, and the gRPC server of the incidents.
type Servers struct {
	// API serves the API group of the database, the preflight webhook and the health endpoints.
	API *aggregatedapiserver.Server

	// GRPC serves the incident gRPC API.
	GRPC *incidentserver.Server
}

// PrepareRun adds the readiness of the gRPC server to /readyz, and prepares the generic server and the gRPC server.
func (s *Servers) PrepareRun() (preparedServers, error) {
	grpcCheck := healthz.NamedCheck(grpcServerCheck, func(*http.Request) error {
		return s.GRPC.ReadinessCheck()
	})

	if err := s.API.GenericAPIServer.AddReadyzChecks(grpcCheck); err != nil {
		return preparedServers{}, fmt.Errorf("failed to add the readiness check of the gRPC server: %w", err)
	}

	return preparedServers{
		generic:      s.API.GenericAPIServer,
		runAPIServer: s.API.GenericAPIServer.PrepareRun().RunWithContext,
		runGRPC:      s.GRPC.PrepareRun().Run,
	}, nil
}
