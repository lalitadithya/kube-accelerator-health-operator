package app

import (
	"fmt"
	"net"

	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/utils/clock"
	netutils "k8s.io/utils/net"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/options"
	generatedopenapi "github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/generated/openapi"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/server"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/store"
)

// openAPITitle is the title of the OpenAPI documents of the apiserver.
const openAPITitle = "API server of the accelerator health pipeline"

// NewConfig returns the configuration of the apiserver, but runs nothing. With
// no --tls-cert-file, it makes a self-signed server certificate in
// --cert-dir. It binds the listener, and it reads the configuration of the
// delegated authentication from the cluster. The store is in memory, and it
// is empty.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/cmd/server/start.go: WardleServerOptions.Config
// metrics-server: cmd/metrics-server/app/options/options.go: Options.ApiserverConfig
func NewConfig(opts options.CompletedOptions) (*server.Config, error) {
	recommended := opts.RecommendedOptions

	if err := recommended.SecureServing.MaybeDefaultWithSelfSignedCerts("localhost", nil,
		[]net.IP{netutils.ParseIPSloppy("127.0.0.1")}); err != nil {
		return nil, fmt.Errorf("failed to create the self-signed server certificate: %w", err)
	}

	config := genericapiserver.NewRecommendedConfig(server.Codecs)

	if err := opts.GenericServerRunOptions.ApplyTo(&config.Config); err != nil {
		return nil, err
	}

	// The delegated authentication adds its security definitions to the
	// OpenAPI configuration, so the configuration comes first.
	namer := server.NewDefinitionNamer()
	config.OpenAPIConfig = genericapiserver.DefaultOpenAPIConfig(generatedopenapi.GetOpenAPIDefinitions, namer)
	config.OpenAPIConfig.Info.Title = openAPITitle
	config.OpenAPIV3Config = genericapiserver.DefaultOpenAPIV3Config(generatedopenapi.GetOpenAPIDefinitions, namer)
	config.OpenAPIV3Config.Info.Title = openAPITitle

	if err := recommended.ApplyTo(config); err != nil {
		return nil, err
	}

	return &server.Config{
		GenericConfig: config,
		ExtraConfig: server.ExtraConfig{
			Store:          store.NewMemory(),
			Clock:          clock.RealClock{},
			ServeIncidents: opts.ServeIncidents,
		},
	}, nil
}
