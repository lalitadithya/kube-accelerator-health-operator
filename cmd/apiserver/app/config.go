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

// Config is the configuration of the apiserver: the generic API server, the gRPC server of the incident service, and
// the client of the kube-apiserver.
type Config struct {
	Options options.CompletedOptions

	// APIServer is the configuration of the generic API server.
	APIServer *server.Config

	// GRPC is the configuration of the gRPC server of the incident service.
	GRPC *grpcserver.Config

	// Client reads the Nodes, and in the CRD mode it also writes the custom resources. It reads the kube-apiserver,
	// with no cache.
	Client client.Client

	// TokenReviews creates the TokenReviews of the callers of the incident gRPC API, with its own rate limit and a
	// timeout (see newTokenReviewClient).
	TokenReviews kubernetes.Interface

	// ConfigMaps watches the ConfigMaps of the circuit breakers, for the safeguards of the incident service.
	ConfigMaps kubernetes.Interface

	// Policies are the PipelinePolicies at the start, for the safeguards of the incident service. A change of a policy
	// takes effect at the next start, as for the controllers.
	Policies *pipelinepolicy.Policies

	// Tracer starts the traces: the spans of the Report calls, and of the writes of the Incidents (see
	// tracing.RootSampler). The other spans of the apiserver use the tracer provider of the generic server, which
	// starts no trace.
	Tracer componenttracing.TracerProvider
}

type completedConfig struct {
	Options options.CompletedOptions

	APIServer server.CompletedConfig

	GRPC grpcserver.CompletedConfig

	Client client.Client

	TokenReviews kubernetes.Interface

	ConfigMaps kubernetes.Interface

	Policies *pipelinepolicy.Policies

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

// NewConfig returns the configuration of the apiserver, but runs nothing. It makes the configuration of the generic
// API server (see NewAPIServerConfig). It creates the clients of the kube-apiserver, and reads the PipelinePolicies
// for the safeguards of the incident service. It binds the listener of the gRPC API, and loads its certificate: the
// certificate of the secure port.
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

	// The gRPC API serves the certificate of the secure port, with its cipher suites and its minimum version: one
	// certificate for each port of the apiserver. NewAPIServerConfig set the self-signed certificate of --cert-dir
	// when no --tls-cert-file is set.
	secure := opts.RecommendedOptions.SecureServing
	opts.GRPC.CertFile, opts.GRPC.KeyFile = secure.ServerCert.CertKey.CertFile, secure.ServerCert.CertKey.KeyFile
	opts.GRPC.CipherSuites, opts.GRPC.MinTLSVersion = secure.CipherSuites, secure.MinTLSVersion

	if err := opts.GRPC.ApplyTo(ctx, &c.GRPC.SecureServing); err != nil {
		disconnect(apiServer)

		return nil, err
	}

	// The traces start in the gRPC server, and in the writes of the incident service (see CreateServer).
	if c.Tracer, err = tracing.NewProvider(ctx, opts.Tracing, serviceName,
		tracing.RootSampler(opts.Tracing, incidentservice.WriteSpanName)); err != nil {
		disconnect(apiServer)

		return nil, err
	}

	c.GRPC.TracerProvider = c.Tracer

	return c, nil
}

// tokenReviewTimeout is the longest time of one TokenReview call. client-go sets no timeout, and a kube-apiserver that
// does not answer would else hold the request of the caller open.
// NVSentinel: platform-connectors/pkg/auth/validator.go: tokenReviewTimeout
const tokenReviewTimeout = 10 * time.Second

// newClient creates the clients of the kube-apiserver. The scheme of the client has the custom resources: the incident
// service uses it for the Incidents and the IncidentReports in the CRD mode. In the MongoDB mode, it uses the loopback
// client of the generic server for them (see CreateServer), and this client only reads the Nodes.
func (c *Config) newClient(opts options.CompletedOptions) error {
	restConfig, err := restConfig(opts.Kubeconfig)
	if err != nil {
		return err
	}

	// Each client sends the trace context of its calls, and records a span for each call in a sampled trace.
	restConfig.Wrap(componenttracing.WrapperFor(c.APIServer.GenericConfig.TracerProvider))

	if c.TokenReviews, err = newTokenReviewClient(restConfig, opts); err != nil {
		return err
	}

	restConfig.QPS = opts.KubeAPIQPS
	restConfig.Burst = opts.KubeAPIBurst

	c.Client, err = client.New(restConfig, client.Options{Scheme: kubeclient.NewScheme(false)})
	if err != nil {
		return fmt.Errorf("failed to create the client of the kube-apiserver: %w", err)
	}

	if c.ConfigMaps, err = kubernetes.NewForConfig(restConfig); err != nil {
		return fmt.Errorf("failed to create the client of the ConfigMaps of the circuit breakers: %w", err)
	}

	return nil
}

// newTokenReviewClient returns the client of the TokenReviews of the callers. Each request of the incident gRPC API
// can need a TokenReview, so the client has its own rate limit (--grpc-token-review-qps and --grpc-token-review-burst):
// with the defaults of client-go, a burst of reports would wait in the limiter of the client. It also has the timeout
// of one TokenReview call. Its only other wrapper is the tracing of base.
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

// NewAPIServerConfig returns the configuration of the generic API server, but runs nothing. With no --tls-cert-file,
// it makes a self-signed server certificate in --cert-dir. It binds the listener, and it reads the configuration of
// the delegated authentication from the cluster. In the MongoDB mode, it connects to MongoDB: the server keeps the
// Incidents and the IncidentReports there, and opens the storage of each resource when it starts.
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

	// The generic server, its loopback client and the commands of MongoDB record spans only in a sampled trace. An
	// example is the trace of a write of the incident service. The generic server shuts its provider down at its end.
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

// mongoDBStorage connects to MongoDB, and returns the storage of each resource there, in the collections of the
// resource. It also returns a function that disconnects the client. Each resource of the process on MongoDB shares
// this client.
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

// connectMongoDB connects to the MongoDB of the connection string in --mongodb-uri-file. The errors do not name the
// connection string, because it can hold credentials.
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

// restConfig returns the configuration of the client of the kube-apiserver: the kubeconfig file, or the in-cluster
// configuration when kubeconfig is empty. It never uses the default kubeconfig of the user.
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
