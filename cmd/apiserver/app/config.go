package app

import (
	"context"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.opentelemetry.io/otel/trace"
	"k8s.io/apiserver/pkg/registry/generic"
	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/flowcontrol"
	componenttracing "k8s.io/component-base/tracing"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	netutils "k8s.io/utils/net"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/options"
	generatedopenapi "github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/generated/openapi"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcserver"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/incidentservice"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/server"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// openAPITitle is the title of the OpenAPI documents of the apiserver.
const openAPITitle = "API server of the accelerator health pipeline"

// serviceName is the service.name of the spans of the apiserver.
const serviceName = "accelerator-health-apiserver"

// Config is the configuration of the apiserver: the generic API server, the gRPC server and the clients.
type Config struct {
	// Options are the completed options of the apiserver.
	Options options.CompletedOptions

	// APIServer is the configuration of the generic API server.
	APIServer *server.Config

	// GRPC is the configuration of the gRPC server of the incident service.
	GRPC *grpcserver.Config

	// Client reads the Nodes from the kube-apiserver with no cache, and writes the custom resources in the CRD mode.
	Client client.Client

	// TokenReviews creates the TokenReviews of the callers of the incident gRPC API.
	TokenReviews kubernetes.Interface

	// ConfigMaps watches the ConfigMaps of the circuit breakers, for the safeguards of the incident service.
	ConfigMaps kubernetes.Interface

	// Policies are the PipelinePolicies at the start, for the safeguards of the incident service.
	Policies *pipelinepolicy.Policies

	// Tracer starts the traces of the Report calls and of the writes of the Incidents.
	Tracer componenttracing.TracerProvider
}

// completedConfig is the Config after Complete.
type completedConfig struct {
	// Options are the completed options of the apiserver.
	Options options.CompletedOptions

	// APIServer is the completed configuration of the generic API server.
	APIServer server.CompletedConfig

	// GRPC is the completed configuration of the gRPC server of the incident service.
	GRPC grpcserver.CompletedConfig

	// Client reads the Nodes from the kube-apiserver with no cache, and writes the custom resources in the CRD mode.
	Client client.Client

	// TokenReviews creates the TokenReviews of the callers of the incident gRPC API.
	TokenReviews kubernetes.Interface

	// ConfigMaps watches the ConfigMaps of the circuit breakers, for the safeguards of the incident service.
	ConfigMaps kubernetes.Interface

	// Policies are the PipelinePolicies at the start, for the safeguards of the incident service.
	Policies *pipelinepolicy.Policies

	// Tracer starts the traces of the Report calls and of the writes of the Incidents.
	Tracer componenttracing.TracerProvider
}

// CompletedConfig is the Config after Complete.
type CompletedConfig struct {
	// Only this package can create the private pointer, so a CompletedConfig comes from Complete.
	*completedConfig
}

// Complete fills in the fields that have no value.
func (c *Config) Complete() CompletedConfig {
	return CompletedConfig{&completedConfig{
		Options:      c.Options,
		APIServer:    c.APIServer.Complete(),
		GRPC:         c.GRPC.Complete(),
		Client:       c.Client,
		TokenReviews: c.TokenReviews,
		ConfigMaps:   c.ConfigMaps,
		Policies:     c.Policies,
		Tracer:       c.Tracer,
	}}
}

// NewConfig returns the configuration of the apiserver, with its clients and its listeners, but runs nothing.
func NewConfig(ctx context.Context, opts options.CompletedOptions) (*Config, error) {
	apiServer, err := NewAPIServerConfig(ctx, opts)
	if err != nil {
		return nil, err
	}

	c := &Config{Options: opts, APIServer: apiServer, GRPC: grpcserver.NewConfig()}

	if err := c.newClient(opts); err != nil {
		disconnect(apiServer)

		return nil, err
	}

	registerSharedMetrics()

	if c.Policies, err = pipelinepolicy.Load(ctx, c.Client); err != nil {
		disconnect(apiServer)

		return nil, err
	}

	secure := opts.RecommendedOptions.SecureServing
	opts.GRPC.CertFile, opts.GRPC.KeyFile = secure.ServerCert.CertKey.CertFile, secure.ServerCert.CertKey.KeyFile
	opts.GRPC.CipherSuites, opts.GRPC.MinTLSVersion = secure.CipherSuites, secure.MinTLSVersion

	if err := opts.GRPC.ApplyTo(ctx, &c.GRPC.SecureServing); err != nil {
		disconnect(apiServer)

		return nil, err
	}

	if c.Tracer, err = tracing.NewProvider(ctx, opts.Tracing, serviceName,
		tracing.RootSampler(opts.Tracing, incidentservice.WriteSpanName)); err != nil {
		disconnect(apiServer)

		return nil, err
	}

	c.GRPC.TracerProvider = c.Tracer

	return c, nil
}

// tokenReviewTimeout is the longest time of one TokenReview call, because client-go sets no timeout.
// NVSentinel: platform-connectors/pkg/auth/validator.go: tokenReviewTimeout
const tokenReviewTimeout = 10 * time.Second

// newClient creates the clients of the kube-apiserver, with the scheme of the custom resources of the CRD mode.
func (c *Config) newClient(opts options.CompletedOptions) error {
	restConfig, err := restConfig(opts.Kubeconfig)
	if err != nil {
		return err
	}

	restConfig.Wrap(componenttracing.WrapperFor(c.APIServer.GenericConfig.TracerProvider))

	if c.TokenReviews, err = newTokenReviewClient(restConfig, opts); err != nil {
		return err
	}

	restConfig.QPS = opts.KubeAPIQPS
	restConfig.Burst = opts.KubeAPIBurst
	restConfig.RateLimiter = flowcontrol.NewTokenBucketRateLimiter(opts.KubeAPIQPS, opts.KubeAPIBurst)

	c.Client, err = client.New(restConfig, client.Options{Scheme: kubeclient.NewScheme(false)})
	if err != nil {
		return fmt.Errorf("failed to create the client of the kube-apiserver: %w", err)
	}

	if c.ConfigMaps, err = kubernetes.NewForConfig(restConfig); err != nil {
		return fmt.Errorf("failed to create the client of the ConfigMaps of the circuit breakers: %w", err)
	}

	return nil
}

// newTokenReviewClient returns the client of the TokenReviews of the callers, with its own rate limit and a timeout.
// NVSentinel: platform-connectors/pkg/auth/validator.go: NewTokenReviewValidator
func newTokenReviewClient(base *rest.Config, opts options.CompletedOptions) (kubernetes.Interface, error) {
	reviews := rest.CopyConfig(base)
	reviews.QPS = opts.TokenReviewQPS
	reviews.Burst = opts.TokenReviewBurst
	reviews.Timeout = tokenReviewTimeout

	clientset, err := kubernetes.NewForConfig(reviews)
	if err != nil {
		return nil, fmt.Errorf("failed to create the client of the TokenReviews: %w", err)
	}

	return clientset, nil
}

// disconnect closes the connections that the storages of config share, after an error of NewConfig.
func disconnect(config *server.Config) {
	if config.ExtraConfig.Disconnect != nil {
		config.ExtraConfig.Disconnect()
	}
}

// NewAPIServerConfig returns the configuration of the generic API server: its certificate, listener and storages.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/cmd/server/start.go: WardleServerOptions.Config
// metrics-server: cmd/metrics-server/app/options/options.go: Options.ApiserverConfig
func NewAPIServerConfig(ctx context.Context, opts options.CompletedOptions) (*server.Config, error) {
	recommended := opts.RecommendedOptions

	if err := recommended.SecureServing.MaybeDefaultWithSelfSignedCerts("localhost", nil,
		[]net.IP{netutils.ParseIPSloppy("127.0.0.1")}); err != nil {
		return nil, fmt.Errorf("failed to create the self-signed server certificate: %w", err)
	}

	config := genericapiserver.NewRecommendedConfig(server.Codecs)

	if err := opts.GenericServerRunOptions.ApplyTo(&config.Config); err != nil {
		return nil, err
	}

	namer := server.NewDefinitionNamer()
	config.OpenAPIConfig = genericapiserver.DefaultOpenAPIConfig(generatedopenapi.GetOpenAPIDefinitions, namer)
	config.OpenAPIConfig.Info.Title = openAPITitle
	config.OpenAPIV3Config = genericapiserver.DefaultOpenAPIV3Config(generatedopenapi.GetOpenAPIDefinitions, namer)
	config.OpenAPIV3Config.Info.Title = openAPITitle

	if err := recommended.ApplyTo(config); err != nil {
		return nil, err
	}

	var err error
	if config.TracerProvider, err = tracing.NewProvider(ctx, opts.Tracing, serviceName,
		tracing.ChildSampler()); err != nil {
		return nil, err
	}

	config.LoopbackClientConfig.Wrap(componenttracing.WrapperFor(config.TracerProvider))

	extra := server.ExtraConfig{Clock: clock.RealClock{}}

	if opts.MongoDB() {
		if extra.Storage, extra.Disconnect, err = mongoDBStorage(ctx, opts, config.TracerProvider); err != nil {
			return nil, err
		}
	}

	return &server.Config{GenericConfig: config, ExtraConfig: extra}, nil
}

// mongoDBStorage returns the storages of the resources on one client of MongoDB, and a function that disconnects it.
func mongoDBStorage(ctx context.Context, opts options.CompletedOptions, tracerProvider trace.TracerProvider) (
	generic.StorageDecorator, func(), error) {
	client, err := connectMongoDB(ctx, opts, tracerProvider)
	if err != nil {
		return nil, nil, err
	}

	disconnect := func() {
		if err := mongodb.Disconnect(client); err != nil {
			klog.ErrorS(err, "Failed to disconnect from MongoDB")
		}
	}

	return mongodb.NewDecorator(client, opts.MongoDBDatabase), disconnect, nil
}

// connectMongoDB connects to the MongoDB of --mongodb-uri-file; its errors never show the connection string.
func connectMongoDB(ctx context.Context, opts options.CompletedOptions, tracerProvider trace.TracerProvider) (
	*mongo.Client, error) {
	data, err := os.ReadFile(opts.MongoDBURIFile)
	if err != nil {
		return nil, fmt.Errorf("failed to read the connection string of MongoDB: %w", err)
	}

	ctx, cancel := context.WithTimeout(ctx, opts.MongoDBTimeout)
	defer cancel()

	client, err := mongodb.Connect(ctx, strings.TrimSpace(string(data)), opts.MongoDBTimeout,
		mongodb.WithTracerProvider(tracerProvider))
	if err != nil {
		return nil, fmt.Errorf("failed to connect to MongoDB with the connection string in %s: %w",
			opts.MongoDBURIFile, err)
	}

	return client, nil
}

// restConfig returns the configuration of kubeconfig, or the in-cluster one, and never the default kubeconfig.
func restConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig == "" {
		config, err := rest.InClusterConfig()
		if err != nil {
			return nil, fmt.Errorf("failed to load the in-cluster configuration; set --kubeconfig outside a cluster: %w", err)
		}

		return config, nil
	}

	config, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		return nil, fmt.Errorf("failed to load kubeconfig %s: %w", kubeconfig, err)
	}

	return config, nil
}
