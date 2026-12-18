package app

import (
	"context"
	"fmt"
	"net"
	"os"
	"strings"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"k8s.io/apiserver/pkg/registry/generic"
	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	netutils "k8s.io/utils/net"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/options"
	generatedopenapi "github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/generated/openapi"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcserver"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/server"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/sqlite"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
)

// openAPITitle is the title of the OpenAPI documents of the apiserver.
const openAPITitle = "API server of the accelerator health pipeline"

// Config is the configuration of the apiserver: the aggregated API server, the gRPC server of the incident service,
// and the client of the Incidents.
type Config struct {
	Options options.CompletedOptions

	// APIServer is the configuration of the aggregated API server.
	APIServer *server.Config

	// GRPC is the configuration of the gRPC server of the incident service.
	GRPC *grpcserver.Config

	// Client writes the Incidents. It reads the kube-apiserver, with no cache.
	Client client.Client
}

type completedConfig struct {
	Options options.CompletedOptions

	APIServer server.CompletedConfig

	GRPC grpcserver.CompletedConfig

	Client client.Client
}

// CompletedConfig is the Config after Complete.
type CompletedConfig struct {
	// Only this package can create the private pointer, so a CompletedConfig comes from Complete.
	*completedConfig
}

// Complete fills in the fields that have no value.
func (c *Config) Complete() CompletedConfig {
	return CompletedConfig{&completedConfig{
		Options:   c.Options,
		APIServer: c.APIServer.Complete(),
		GRPC:      c.GRPC.Complete(),
		Client:    c.Client,
	}}
}

// NewConfig returns the configuration of the apiserver, but runs nothing. It makes the configuration of the
// aggregated API server (see NewAPIServerConfig). It creates the client of the kube-apiserver, binds the listener of
// the gRPC API, and loads its certificate.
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

	if err := opts.GRPC.ApplyTo(ctx, &c.GRPC.SecureServing); err != nil {
		disconnect(apiServer)

		return nil, err
	}

	return c, nil
}

// newClient creates the client of the Incidents. Its scheme has the Incidents in the group of the apiserver with
// --serve-incidents, else in the group of the CRD. It still connects to the kube-apiserver, which sends the requests of
// the group of the apiserver to the replicas of the apiserver.
func (c *Config) newClient(opts options.CompletedOptions) error {
	restConfig, err := restConfig(opts.Kubeconfig)
	if err != nil {
		return err
	}

	restConfig.QPS = opts.KubeAPIQPS
	restConfig.Burst = opts.KubeAPIBurst

	c.Client, err = client.New(restConfig, client.Options{Scheme: kubeclient.NewScheme(opts.ServeIncidents)})
	if err != nil {
		return fmt.Errorf("failed to create the client of the kube-apiserver: %w", err)
	}

	return nil
}

// disconnect closes the connections that the storages of config share, after an error of NewConfig.
func disconnect(config *server.Config) {
	if config.ExtraConfig.Disconnect != nil {
		config.ExtraConfig.Disconnect()
	}
}

// NewAPIServerConfig returns the configuration of the aggregated API server, but runs nothing. With no
// --tls-cert-file, it makes a self-signed server certificate in --cert-dir. It binds the listener, and it reads the
// configuration of the delegated authentication from the cluster. The IncidentReports are in the SQLite file of
// --sqlite-path, or else in MongoDB. The Incidents of --serve-incidents are in MongoDB. The server opens each storage
// when it starts. For MongoDB, NewAPIServerConfig connects to it.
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

	extra := server.ExtraConfig{
		Clock:          clock.RealClock{},
		ServeIncidents: opts.ServeIncidents,
	}

	if opts.SQLitePath != "" {
		extra.ReportsStorage = sqlite.NewDecorator(opts.SQLitePath)
	}

	if opts.ServeIncidents || opts.SQLitePath == "" {
		storage, disconnect, err := mongoDBStorage(ctx, opts)
		if err != nil {
			return nil, err
		}

		extra.Disconnect = disconnect

		if opts.ServeIncidents {
			extra.IncidentsStorage = mvcc.WithWatchCache(storage)
		}

		if opts.SQLitePath == "" {
			extra.ReportsStorage = storage
		}
	}

	return &server.Config{GenericConfig: config, ExtraConfig: extra}, nil
}

// mongoDBStorage connects to MongoDB, and returns the storage of each resource there, in the collections of the
// resource. The Incidents are behind the watch cache. The IncidentReports serve no watch, so they need no cache. It
// also returns a function that disconnects the client. Each resource of the process on MongoDB shares this client.
func mongoDBStorage(ctx context.Context, opts options.CompletedOptions) (generic.StorageDecorator, func(), error) {
	client, err := connectMongoDB(ctx, opts)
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
func connectMongoDB(ctx context.Context, opts options.CompletedOptions) (*mongo.Client, error) {
	data, err := os.ReadFile(opts.MongoDBURIFile)
	if err != nil {
		return nil, fmt.Errorf("failed to read the connection string of MongoDB: %w", err)
	}

	ctx, cancel := context.WithTimeout(ctx, opts.MongoDBTimeout)
	defer cancel()

	client, err := mongodb.Connect(ctx, strings.TrimSpace(string(data)), opts.MongoDBTimeout)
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
