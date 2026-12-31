package server

import (
	"fmt"
	"net/http"

	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/apiserver/pkg/server/healthz"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcserver"
)

// Server is the apiserver: the generic API server, and the gRPC server of the incident service.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: WardleServer
type Server struct {
	// GenericAPIServer serves the API group, the webhook and the health endpoints.
	GenericAPIServer *genericapiserver.GenericAPIServer

	// GRPC serves the incident service.
	GRPC *grpcserver.Server
}

// PrepareRun adds the readiness of the gRPC server to /readyz, and prepares the generic server and the gRPC server.
func (s *Server) PrepareRun() (PreparedServer, error) {
	grpcCheck := healthz.NamedCheck("grpc", func(*http.Request) error {
		return s.GRPC.ReadinessCheck()
	})

	if err := s.GenericAPIServer.AddReadyzChecks(grpcCheck); err != nil {
		return PreparedServer{}, fmt.Errorf("failed to add the readiness check of the gRPC server: %w", err)
	}

	return PreparedServer{
		generic:      s.GenericAPIServer,
		runAPIServer: s.GenericAPIServer.PrepareRun().RunWithContext,
		runGRPC:      s.GRPC.PrepareRun().Run,
	}, nil
}
