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
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	netutils "k8s.io/utils/net"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/options"
	generatedopenapi "github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/generated/openapi"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/server"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/sqlite"
)

// openAPITitle is the title of the OpenAPI documents of the apiserver.
const openAPITitle = "API server of the accelerator health pipeline"

// NewConfig returns the configuration of the apiserver, but runs nothing. With
// no --tls-cert-file, it makes a self-signed server certificate in
// --cert-dir. It binds the listener, and it reads the configuration of the
// delegated authentication from the cluster. The IncidentReports are in the
// SQLite file of --sqlite-path, and the Incidents of --serve-incidents are in
// MongoDB: the server opens each storage when it starts. For the Incidents,
// NewConfig connects to MongoDB.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/cmd/server/start.go: WardleServerOptions.Config
// metrics-server: cmd/metrics-server/app/options/options.go: Options.ApiserverConfig
func NewConfig(ctx context.Context, opts options.CompletedOptions) (*server.Config, error) {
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
		ReportsStorage: sqlite.NewDecorator(opts.SQLitePath),
		Clock:          clock.RealClock{},
		ServeIncidents: opts.ServeIncidents,
	}

	if opts.ServeIncidents {
		var err error
		if extra.IncidentsStorage, extra.Disconnect, err = incidentsStorage(ctx, opts); err != nil {
			return nil, err
		}
	}

	return &server.Config{GenericConfig: config, ExtraConfig: extra}, nil
}

// incidentsStorage connects to MongoDB, and returns the storage of the Incidents there, behind the watch cache. It
// also returns a function that disconnects the client. Each resource of the process on MongoDB shares this client.
func incidentsStorage(ctx context.Context, opts options.CompletedOptions) (generic.StorageDecorator, func(), error) {
	client, err := connectMongoDB(ctx, opts)
	if err != nil {
		return nil, nil, err
	}

	disconnect := func() {
		if err := mongodb.Disconnect(client); err != nil {
			klog.ErrorS(err, "Failed to disconnect from MongoDB")
		}
	}

	return mvcc.WithWatchCache(mongodb.NewDecorator(client, opts.MongoDBDatabase)), disconnect, nil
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
