package app

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	auditinternal "k8s.io/apiserver/pkg/apis/audit"
	"k8s.io/apiserver/pkg/audit"
	"k8s.io/apiserver/pkg/authorization/authorizer"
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
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiserveroptions "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/auditfile"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/authorization"
	generatedopenapi "github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/generated/openapi"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcserver"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/incidentwebhook"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/registry/incidentreport"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/server"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/groupcommit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/grouplock"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/postgresql"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/override"
	incidentservice "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/service"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecyclepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/preflight"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/validationtests"
)

// openAPITitle is the title of the OpenAPI documents of the apiserver.
const openAPITitle = "API server of the accelerator health pipeline"

// serviceName is the service.name of the spans of the apiserver.
const serviceName = "accelerator-health-apiserver"

// Config is the configuration of the apiserver: the generic API server, the gRPC server and the clients.
type Config struct {
	// Options are the completed options of the apiserver.
	Options apiserveroptions.CompletedOptions

	// APIServer is the configuration of the generic API server.
	APIServer *server.Config

	// GRPC is the configuration of the gRPC server of the incident service.
	GRPC *grpcserver.Config

	// Client reads the policies, and writes the webhook entry and the custom resources, with no cache.
	Client client.Client

	// Nodes is the cache of the names and the UIDs of the Nodes, which the incident service reads.
	Nodes ctrlcache.Cache

	// Reviews creates the TokenReviews and the SubjectAccessReviews of the callers of the incident gRPC API.
	Reviews kubernetes.Interface

	// Policies are the PipelinePolicies at the start, for the skips of the incident service.
	Policies *pipelinepolicy.Policies

	// Overrides are the override rules of the incident service at the start, or nil for none.
	Overrides *override.Overrides

	// Preflight is the preflight webhook, with the Preflight rules and the ValidationTests at the start.
	Preflight *preflight.Webhook

	// IncidentWebhook checks the writes of the Incidents and the IncidentReports of custom resources, or is nil.
	IncidentWebhook *incidentwebhook.Webhook

	// Tracer starts the traces of the Report calls and of the writes of the Incidents.
	Tracer componenttracing.TracerProvider
}

// completedConfig is the Config after Complete.
type completedConfig struct {
	// Options are the completed options of the apiserver.
	Options apiserveroptions.CompletedOptions

	// APIServer is the completed configuration of the generic API server.
	APIServer server.CompletedConfig

	// GRPC is the completed configuration of the gRPC server of the incident service.
	GRPC grpcserver.CompletedConfig

	// Client reads the policies, and writes the webhook entry and the custom resources, with no cache.
	Client client.Client

	// Nodes is the cache of the names and the UIDs of the Nodes, which the incident service reads.
	Nodes ctrlcache.Cache

	// Reviews creates the TokenReviews and the SubjectAccessReviews of the callers of the incident gRPC API.
	Reviews kubernetes.Interface

	// Policies are the PipelinePolicies at the start, for the skips of the incident service.
	Policies *pipelinepolicy.Policies

	// Overrides are the override rules of the incident service at the start, or nil for none.
	Overrides *override.Overrides

	// Preflight is the preflight webhook, with the Preflight rules and the ValidationTests at the start.
	Preflight *preflight.Webhook

	// IncidentWebhook checks the writes of the Incidents and the IncidentReports of custom resources, or is nil.
	IncidentWebhook *incidentwebhook.Webhook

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
		Options:         c.Options,
		APIServer:       c.APIServer.Complete(),
		GRPC:            c.GRPC.Complete(),
		Client:          c.Client,
		Nodes:           c.Nodes,
		Reviews:         c.Reviews,
		Policies:        c.Policies,
		Overrides:       c.Overrides,
		Preflight:       c.Preflight,
		IncidentWebhook: c.IncidentWebhook,
		Tracer:          c.Tracer,
	}}
}

// NewConfig returns the configuration of the apiserver, with its clients and its listeners, but runs nothing.
func NewConfig(ctx context.Context, opts apiserveroptions.CompletedOptions) (_ *Config, err error) {
	exporter, err := tracing.NewExporter(ctx, opts.Tracing)
	if err != nil {
		return nil, fmt.Errorf("failed to create the exporter of the spans: %w", err)
	}

	apiServer, err := NewAPIServerConfig(ctx, opts, exporter)
	if err != nil {
		return nil, fmt.Errorf("failed to create the configuration of the API server: %w", err)
	}

	defer func() {
		if err != nil {
			apiServer.ExtraConfig.Disconnect()
		}
	}()

	config := &Config{
		Options:   opts,
		APIServer: apiServer,
		GRPC:      &grpcserver.Config{},
	}

	if err = config.newClient(); err != nil {
		return nil, fmt.Errorf("failed to create the clients: %w", err)
	}

	registerMetrics()
	setFeatureFlags(opts)

	tests, err := config.loadRules(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to load the rules and the tests: %w", err)
	}

	if err = config.newWebhooks(ctx, tests); err != nil {
		return nil, fmt.Errorf("failed to create the webhooks: %w", err)
	}

	secure := opts.RecommendedOptions.SecureServing
	opts.GRPC.CertFile = secure.ServerCert.CertKey.CertFile
	opts.GRPC.KeyFile = secure.ServerCert.CertKey.KeyFile
	opts.GRPC.CipherSuites = secure.CipherSuites
	opts.GRPC.MinTLSVersion = secure.MinTLSVersion

	if err = opts.GRPC.ApplyTo(ctx, &config.GRPC.SecureServing); err != nil {
		return nil, fmt.Errorf("failed to apply the serving options of the gRPC API: %w", err)
	}

	rootSampler := tracing.RootSampler(opts.Tracing, incidentservice.WriteSpanName)

	config.Tracer, err = tracing.NewProvider(ctx, exporter, serviceName, rootSampler)
	if err != nil {
		return nil, fmt.Errorf("failed to create the tracer provider of the incident service: %w", err)
	}

	if exporter != nil {
		config.GRPC.TracerProvider = config.Tracer
	}

	return config, nil
}

// loadRules reads the PipelinePolicies, the override rules and the ValidationTests, and checks the revalidation tests.
func (c *Config) loadRules(ctx context.Context) (map[string]*incidentv1alpha1.ValidationTest, error) {
	var err error

	if c.Policies, err = pipelinepolicy.Load(ctx, c.Client); err != nil {
		return nil, fmt.Errorf("failed to load the PipelinePolicies: %w", err)
	}

	pipelinepolicy.InitIncidentService(c.Policies)

	if c.Overrides, err = override.Load(c.Options.OverrideConfig); err != nil {
		return nil, fmt.Errorf("failed to load the override rules: %w", err)
	}

	tests, err := validationtests.Load(ctx, c.Options.ValidationTestDirs)
	if err != nil {
		return nil, fmt.Errorf("failed to load the ValidationTests: %w", err)
	}

	if err = pipelinepolicy.CheckTests(c.Policies, tests); err != nil {
		return nil, fmt.Errorf("failed to check the tests of the PipelinePolicies: %w", err)
	}

	return tests, nil
}

// newPreflightWebhook reads the LifecyclePolicies and the entry template, and returns the webhook with the tests.
func newPreflightWebhook(
	ctx context.Context,
	opts apiserveroptions.CompletedOptions,
	reader client.Reader,
	tests map[string]*incidentv1alpha1.ValidationTest,
) (*preflight.Webhook, error) {
	policies, err := lifecyclepolicy.Load(ctx, reader)
	if err != nil {
		return nil, fmt.Errorf("failed to load the LifecyclePolicies: %w", err)
	}

	lifecyclepolicy.InitTrigger(policies, incidentv1alpha1.LifecycleTriggerPreflight)

	var template *admissionregistrationv1.MutatingWebhookConfiguration

	if opts.PreflightWebhookTemplate != "" {
		if template, err = preflight.ReadTemplate(opts.PreflightWebhookTemplate); err != nil {
			return nil, fmt.Errorf("failed to read --preflight-webhook-template: %w", err)
		}
	}

	webhook, err := preflight.NewWebhook(ctx, policies, tests, template, opts.IncidentRelaySocket)
	if err != nil {
		return nil, fmt.Errorf("failed to check the Preflight rules: %w", err)
	}

	return webhook, nil
}

// newWebhooks creates the preflight webhook with the tests, and the webhook of the Incidents when it is on.
func (c *Config) newWebhooks(ctx context.Context, tests map[string]*incidentv1alpha1.ValidationTest) error {
	var err error

	if c.Preflight, err = newPreflightWebhook(ctx, c.Options, c.Client, tests); err != nil {
		return fmt.Errorf("failed to create the preflight webhook: %w", err)
	}

	if c.IncidentWebhook, err = c.newIncidentWebhook(ctx); err != nil {
		return fmt.Errorf("failed to create the webhook of the Incidents: %w", err)
	}

	return nil
}

// newIncidentWebhook returns the webhook of --incident-webhook-enabled with the user of a SelfSubjectReview, or nil.
func (c *Config) newIncidentWebhook(ctx context.Context) (*incidentwebhook.Webhook, error) {
	if !c.Options.IncidentWebhookEnabled {
		return nil, nil
	}

	review, err := c.Reviews.AuthenticationV1().
		SelfSubjectReviews().
		Create(ctx, &authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to read the user of the apiserver with a SelfSubjectReview: %w", err)
	}

	username := review.Status.UserInfo.Username
	klog.InfoS("The webhook of the Incidents takes the writes of this user as the writes of the incident service",
		"user", username)

	return incidentwebhook.New(username, c.APIServer.ExtraConfig.IncidentController), nil
}

// tokenReviewTimeout is the longest time of one TokenReview or SubjectAccessReview call: client-go sets no timeout.
// NVSentinel: platform-connectors/pkg/auth/validator.go: tokenReviewTimeout
const tokenReviewTimeout = 10 * time.Second

// newClient creates the clients of the kube-apiserver, and the Node cache, which starts with the server.
func (c *Config) newClient() error {
	base, err := restConfig(c.Options.Kubeconfig)
	if err != nil {
		return fmt.Errorf("failed to load the client configuration: %w", err)
	}

	base.Wrap(componenttracing.WrapperFor(c.APIServer.GenericConfig.TracerProvider))

	if c.Reviews, err = newReviewClient(base, c.Options); err != nil {
		return fmt.Errorf("failed to create the client of the reviews: %w", err)
	}

	limited := rest.CopyConfig(base)
	limited.QPS = c.Options.KubeAPIQPS
	limited.Burst = c.Options.KubeAPIBurst
	limited.RateLimiter = flowcontrol.NewTokenBucketRateLimiter(c.Options.KubeAPIQPS, c.Options.KubeAPIBurst)

	c.Client, err = client.New(limited, client.Options{Scheme: kubeclient.NewScheme(false)})
	if err != nil {
		return fmt.Errorf("failed to create the client of the kube-apiserver: %w", err)
	}

	c.Nodes, err = ctrlcache.New(limited, healthcache.NodeMetadataOptions())
	if err != nil {
		return fmt.Errorf("failed to create the cache of the Nodes: %w", err)
	}

	return nil
}

// newReviewClient returns the client of the reviews of the callers, with its own rate limit and a timeout.
// NVSentinel: platform-connectors/pkg/auth/validator.go: NewTokenReviewValidator
func newReviewClient(base *rest.Config, opts apiserveroptions.CompletedOptions) (kubernetes.Interface, error) {
	reviews := rest.CopyConfig(base)
	reviews.QPS = opts.AuthReviewQPS
	reviews.Burst = opts.AuthReviewBurst
	reviews.Timeout = tokenReviewTimeout

	clientset, err := kubernetes.NewForConfig(reviews)
	if err != nil {
		return nil, fmt.Errorf("failed to create the clientset: %w", err)
	}

	return clientset, nil
}

// NewAPIServerConfig returns the configuration of the generic API server, whose tracer provider shares the exporter.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/cmd/server/start.go: WardleServerOptions.Config
// metrics-server: cmd/metrics-server/app/options/options.go: Options.ApiserverConfig
func NewAPIServerConfig(
	ctx context.Context,
	opts apiserveroptions.CompletedOptions,
	exporter sdktrace.SpanExporter,
) (*server.Config, error) {
	recommended := opts.RecommendedOptions
	alternateIPs := []net.IP{netutils.ParseIPSloppy("127.0.0.1")}

	err := recommended.SecureServing.MaybeDefaultWithSelfSignedCerts("localhost", nil, alternateIPs)
	if err != nil {
		return nil, fmt.Errorf("failed to create the self-signed server certificate: %w", err)
	}

	config := genericapiserver.NewRecommendedConfig(server.Codecs)

	if err = opts.GenericServerRunOptions.ApplyTo(&config.Config); err != nil {
		return nil, fmt.Errorf("failed to apply the generic server run options: %w", err)
	}

	namer := server.NewDefinitionNamer()
	config.OpenAPIConfig = genericapiserver.DefaultOpenAPIConfig(generatedopenapi.GetOpenAPIDefinitions, namer)
	config.OpenAPIConfig.Info.Title = openAPITitle
	config.OpenAPIV3Config = genericapiserver.DefaultOpenAPIV3Config(generatedopenapi.GetOpenAPIDefinitions, namer)
	config.OpenAPIV3Config.Info.Title = openAPITitle

	if err = recommended.ApplyTo(config); err != nil {
		return nil, fmt.Errorf("failed to apply the recommended options: %w", err)
	}

	config.Authorization.Authorizer = authorization.NewAllObjectsFirst(config.Authorization.Authorizer)

	config.TracerProvider, err = tracing.NewProvider(ctx, tracing.Shared(exporter), serviceName, tracing.ChildSampler())
	if err != nil {
		return nil, fmt.Errorf("failed to create the tracer provider of the API server: %w", err)
	}

	config.LoopbackClientConfig.Wrap(componenttracing.WrapperFor(config.TracerProvider))

	storageShutdown := make(chan struct{})

	extra := server.ExtraConfig{
		ServeIncidents:      opts.IncidentsInDatabase(),
		ServeReports:        opts.ReportsInDatabase(),
		Clock:               clock.RealClock{},
		Disconnect:          func() {},
		ShutdownStorage:     sync.OnceFunc(func() { close(storageShutdown) }),
		HistoryMaxWatches:   opts.HistoryMaxWatches,
		DatabaseProbePeriod: server.DefaultDatabaseProbePeriod,
	}

	if namespace, name, found := strings.Cut(opts.IncidentControllerServiceAccount, ":"); found {
		extra.IncidentController = namespace + "/" + name
	}

	if extra.AuditPolicy, err = applyAudit(opts, &config.Config); err != nil {
		return nil, fmt.Errorf("failed to apply the audit options: %w", err)
	}

	switch {
	case opts.MongoDB():
		extra.Storage, extra.Disconnect, err = mongoDBStorage(ctx, opts, config.TracerProvider, storageShutdown)
	case opts.PostgreSQL():
		extra.Storage, extra.Disconnect, err = postgreSQLStorage(ctx, opts, storageShutdown)
	}

	if err != nil {
		return nil, fmt.Errorf("failed to create the storages of the database: %w", err)
	}

	return &server.Config{GenericConfig: config, ExtraConfig: extra}, nil
}

// applyAudit locks the audit file, removes the old audit files, applies the options, and returns the gRPC policy.
func applyAudit(
	opts apiserveroptions.CompletedOptions,
	config *genericapiserver.Config,
) (audit.PolicyRuleEvaluator, error) {
	if err := auditfile.Lock(opts.Audit.LogOptions.Path); err != nil {
		return nil, fmt.Errorf("failed to lock the audit file: %w", err)
	}

	if err := auditfile.Prune(opts.Audit.LogOptions.Path, opts.Audit.LogOptions.MaxAge); err != nil {
		return nil, fmt.Errorf("failed to remove the old audit files: %w", err)
	}

	if err := opts.Audit.ApplyTo(config); err != nil {
		return nil, fmt.Errorf("failed to build the audit policy and the audit log: %w", err)
	}

	policy := config.AuditPolicyRuleEvaluator
	if !opts.Database() && policy != nil {
		config.AuditPolicyRuleEvaluator = noRESTAudit{}
	}

	return policy, nil
}

// noRESTAudit is the audit policy of an apiserver with no database, which writes no event for its API: it serves none.
type noRESTAudit struct{}

// EvaluatePolicyRule returns the level None for each request.
func (noRESTAudit) EvaluatePolicyRule(authorizer.Attributes) audit.RequestAuditConfig {
	return audit.RequestAuditConfig{Level: auditinternal.LevelNone}
}

// mongoDBStorage returns the storages of the resources on one client of MongoDB, and a function that disconnects it.
func mongoDBStorage(
	ctx context.Context,
	opts apiserveroptions.CompletedOptions,
	tracerProvider trace.TracerProvider,
	shutdown <-chan struct{},
) (generic.StorageDecorator, func(), error) {
	client, err := connectMongoDB(ctx, opts, tracerProvider)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create the client of MongoDB: %w", err)
	}

	lockClient, err := newLockClient(opts)
	if err != nil {
		lockErr := fmt.Errorf("failed to create the client of the lock: %w", err)

		return nil, nil, errors.Join(lockErr, mongodb.Disconnect(client))
	}

	disconnect := func() {
		if err := mongodb.Disconnect(client); err != nil {
			klog.ErrorS(err, "Failed to disconnect from MongoDB")
		}

		if lockClient != nil {
			lockClient.Close()
		}
	}

	groupOptions := groupcommit.Options{
		MaxWrites:     opts.MongoDBGroupMaxWrites,
		MaxBytes:      opts.MongoDBGroupMaxBytes,
		Timeout:       opts.MongoDBTimeout,
		Shutdown:      shutdown,
		ShutdownDelay: opts.GenericServerRunOptions.ShutdownDelayDuration,
	}

	history := mongodb.History{
		Resource:  incidentreport.Resource,
		Retention: opts.HistoryRetention,
		Clock:     clock.RealClock{},
	}

	return mongodb.NewDecorator(client, opts.MongoDBDatabase, groupOptions, lockClient, history), disconnect, nil
}

// newLockClient returns the client of the lock in the Valkey of --valkey-address, or nil with no address.
func newLockClient(opts apiserveroptions.CompletedOptions) (*grouplock.Client, error) {
	if opts.ValkeyAddress == "" {
		return nil, nil
	}

	lockClient, err := grouplock.NewClient(grouplock.Options{
		Address:      opts.ValkeyAddress,
		PasswordFile: opts.ValkeyPasswordFile,
		CAFile:       opts.ValkeyCAFile,
		TTL:          opts.ValkeyLockTTL,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create the client of Valkey: %w", err)
	}

	klog.InfoS("The groups of writes of MongoDB take the lock in Valkey",
		"address", opts.ValkeyAddress,
		"tls", opts.ValkeyCAFile != "",
		"ttl", opts.ValkeyLockTTL)

	return lockClient, nil
}

// connectMongoDB connects to the MongoDB of --mongodb-uri-file; its errors never show the connection string.
func connectMongoDB(
	ctx context.Context,
	opts apiserveroptions.CompletedOptions,
	tracerProvider trace.TracerProvider,
) (*mongo.Client, error) {
	data, err := os.ReadFile(opts.MongoDBURIFile)
	if err != nil {
		return nil, fmt.Errorf("failed to read the connection string of MongoDB: %w", err)
	}

	connectOptions := []mongodb.ConnectOption{
		mongodb.WithTracerProvider(tracerProvider),
		mongodb.WithStartTimeout(opts.MongoDBStartTimeout),
	}

	if opts.MongoDBCAFile != "" || opts.MongoDBCertFile != "" {
		tlsConfig, err := mongodb.NewTLSConfig(ctx, opts.MongoDBCAFile, opts.MongoDBCertFile, opts.MongoDBKeyFile)
		if err != nil {
			return nil, fmt.Errorf("failed to load the TLS files of MongoDB: %w", err)
		}

		connectOptions = append(connectOptions, mongodb.WithTLS(tlsConfig))
	}

	client, err := mongodb.Connect(ctx, strings.TrimSpace(string(data)), opts.MongoDBTimeout, connectOptions...)
	if err != nil {
		return nil, fmt.Errorf(
			"failed to connect to MongoDB with the connection string in %s: %w",
			opts.MongoDBURIFile,
			err,
		)
	}

	return client, nil
}

// postgreSQLStorage returns the storages of the resources on one client of PostgreSQL, and a function that closes it.
func postgreSQLStorage(
	ctx context.Context,
	opts apiserveroptions.CompletedOptions,
	shutdown <-chan struct{},
) (generic.StorageDecorator, func(), error) {
	client, err := connectPostgreSQL(ctx, opts)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create the client of PostgreSQL: %w", err)
	}

	closeClient := func() {
		if err := client.Close(); err != nil {
			klog.ErrorS(err, "Failed to close the client of PostgreSQL")
		}
	}

	groupOptions := groupcommit.Options{
		MaxWrites:     opts.PostgreSQLGroupMaxWrites,
		MaxBytes:      opts.PostgreSQLGroupMaxBytes,
		Timeout:       opts.PostgreSQLTimeout,
		Shutdown:      shutdown,
		ShutdownDelay: opts.GenericServerRunOptions.ShutdownDelayDuration,
	}

	history := postgresql.History{
		Resource:  incidentreport.Resource,
		Retention: opts.HistoryRetention,
		Clock:     clock.RealClock{},
	}

	return postgresql.NewDecorator(client, opts.PostgreSQLSchema, groupOptions, history), closeClient, nil
}

// connectPostgreSQL connects to the PostgreSQL of --postgresql-uri-file; its errors never show the connection string.
func connectPostgreSQL(ctx context.Context, opts apiserveroptions.CompletedOptions) (*postgresql.Client, error) {
	statements, err := postgresql.LoadStatements(opts.PostgreSQLStatementsFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load the statements of PostgreSQL: %w", err)
	}

	data, err := os.ReadFile(opts.PostgreSQLURIFile)
	if err != nil {
		return nil, fmt.Errorf("failed to read the connection string of PostgreSQL: %w", err)
	}

	connectOptions := postgresql.ConnectOptions{
		SSLMode:            opts.PostgreSQLSSLMode,
		CAFile:             opts.PostgreSQLCAFile,
		CertFile:           opts.PostgreSQLCertFile,
		KeyFile:            opts.PostgreSQLKeyFile,
		Timeout:            opts.PostgreSQLTimeout,
		ConnectTimeout:     opts.PostgreSQLConnectTimeout,
		StartTimeout:       opts.PostgreSQLStartTimeout,
		MaxOpenConnections: opts.PostgreSQLMaxOpenConnections,
		MaxIdleConnections: opts.PostgreSQLMaxIdleConnections,
		ConnectionLifetime: opts.PostgreSQLConnectionLifetime,
		Statements:         statements,
	}

	client, err := postgresql.Connect(ctx, strings.TrimSpace(string(data)), connectOptions)
	if err != nil {
		return nil, fmt.Errorf(
			"failed to connect to PostgreSQL with the connection string in %s: %w",
			opts.PostgreSQLURIFile,
			err,
		)
	}

	return client, nil
}

// restConfig returns the configuration of kubeconfig, or the in-cluster one, and never the default kubeconfig.
func restConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig == "" {
		config, err := rest.InClusterConfig()
		if err != nil {
			return nil, fmt.Errorf("failed to load the in-cluster configuration: %w", err)
		}

		return config, nil
	}

	config, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		return nil, fmt.Errorf("failed to load kubeconfig %s: %w", kubeconfig, err)
	}

	return config, nil
}
