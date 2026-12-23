package options

import (
	"time"

	"github.com/spf13/pflag"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	genericoptions "k8s.io/apiserver/pkg/server/options"
	utilcompatibility "k8s.io/apiserver/pkg/util/compatibility"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	cliflag "k8s.io/component-base/cli/flag"
	basecompatibility "k8s.io/component-base/compatibility"
	logsapi "k8s.io/component-base/logs/api/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcratelimit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcserver/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/preflight"
)

// DefaultTokenAudience is the default audience of the tokens of the callers of the incident gRPC API.
const DefaultTokenAudience = "incident-service.accelerator-health.node.x-k8s.io"

// defaultTokenCacheSize is the default number of TokenReview results that the apiserver keeps.
const defaultTokenCacheSize = 16384

// The defaults of the rate limit of the client of the reviews of each replica: 7 times those of NVSentinel.
// NVSentinel: distros/kubernetes/nvsentinel/values.yaml: platformConnector.deployment.auth.tokenReviewQps
const (
	// defaultAuthReviewQPS is the default QPS of the client of the TokenReviews and the SubjectAccessReviews.
	defaultAuthReviewQPS = 7000
	// defaultAuthReviewBurst is the default burst of the client of the TokenReviews and the SubjectAccessReviews.
	defaultAuthReviewBurst = 14000
)

// The defaults of the rate limit of the client of the kube-apiserver of each replica.
const (
	// defaultKubeAPIQPS is the default QPS of the client of the kube-apiserver.
	defaultKubeAPIQPS = 2100
	// defaultKubeAPIBurst is the default burst of the client of the kube-apiserver.
	defaultKubeAPIBurst = 4200
)

// defaultSecurePort is the default port of the API, as for metrics-server.
const defaultSecurePort = 10250

// init adds the logging gates to the feature gate of k8s.io/apiserver, so that --feature-gates sets both.
func init() {
	utilruntime.Must(logsapi.AddFeatureGates(utilfeature.DefaultMutableFeatureGate))
}

// ServerRunOptions holds the options of the apiserver: the generic server, the gRPC server, the clients and the logs.
type ServerRunOptions struct {
	// GenericServerRunOptions are the generic options of an API server, such as the limits and the feature gates.
	GenericServerRunOptions *genericoptions.ServerRunOptions

	// RecommendedOptions are the options of an aggregated API server: the port, the authentication and authorization.
	RecommendedOptions *genericoptions.RecommendedOptions

	// Logs is the configuration of the logs.
	Logs *logsapi.LoggingConfiguration

	// MongoDBURIFile is the file with the connection string of MongoDB, which selects the MongoDB mode.
	MongoDBURIFile string

	// MongoDBDatabase is the database of the apiserver in MongoDB.
	MongoDBDatabase string

	// MongoDBTimeout is the longest time of one operation on MongoDB, with its retries.
	MongoDBTimeout time.Duration

	// MongoDBCAFile is the file of the CA certificates of the server certificate of MongoDB.
	MongoDBCAFile string

	// MongoDBCertFile is the file of the client certificate of the apiserver for MongoDB.
	MongoDBCertFile string

	// MongoDBKeyFile is the file of the key of the client certificate for MongoDB.
	MongoDBKeyFile string

	// GRPC holds the options of the gRPC server of the incident service.
	GRPC *options.SecureServingOptions

	// Kubeconfig is the kubeconfig file of the cluster, or empty for the in-cluster configuration.
	Kubeconfig string
	// KubeAPIQPS is the QPS of the client of the incident service to the kube-apiserver.
	KubeAPIQPS float32
	// KubeAPIBurst is the burst of the client of the incident service to the kube-apiserver.
	KubeAPIBurst int

	// HistoryEnabled makes the incident service create an IncidentReport for each incident.
	HistoryEnabled bool

	// OverrideConfig is the YAML file of the OverrideConfiguration of the incident service, or empty for none.
	OverrideConfig string

	// TokenAudience is the audience of the tokens of the callers of the incident gRPC API.
	TokenAudience string
	// AuthorizationNamespace is the namespace of the Roles and the RoleBindings of the callers of the incident gRPC API.
	AuthorizationNamespace string
	// IncidentControllerServiceAccount is the service account, as <namespace>:<name>, of the incident controller.
	IncidentControllerServiceAccount string
	// TokenCacheSize is the number of TokenReview results that the apiserver keeps.
	TokenCacheSize int
	// AuthReviewQPS is the QPS of the client of the TokenReviews and the SubjectAccessReviews.
	AuthReviewQPS float32
	// AuthReviewBurst is the burst of the client of the TokenReviews and the SubjectAccessReviews.
	AuthReviewBurst int

	// MaxCallsInFlight is the most calls of the incident gRPC API that each replica runs at one time.
	MaxCallsInFlight int
	// PrimaryLimits are the primary rate limits of the reports of each replica.
	PrimaryLimits grpcratelimit.PrimaryLimits
	// SecondaryLimits are the secondary rate limits of the reports of each replica.
	SecondaryLimits grpcratelimit.SecondaryLimits

	// TracingConfigFile is the file of the tracing configuration, or empty for no tracing.
	TracingConfigFile string

	// Audit holds the audit policy and the audit log of the incident gRPC API, and of the API of the MongoDB mode.
	Audit *genericoptions.AuditOptions

	// ValidationTestDirs are the folders of the files of the ValidationTests, with one ValidationTest in each file.
	ValidationTestDirs []string
	// PreflightWebhookTemplate is the file of the entry template of the preflight webhook, or empty for no entry.
	PreflightWebhookTemplate string
	// IncidentRelaySocket is the unix socket of the incident relay of the node-agent, which each preflight check gets.
	IncidentRelaySocket string
}

// MongoDB reports whether the apiserver is in the MongoDB mode: it has a file of the connection string of MongoDB.
func (s *ServerRunOptions) MongoDB() bool {
	return s.MongoDBURIFile != ""
}

// defaultMongoDBTimeout is the default of MongoDBTimeout.
const defaultMongoDBTimeout = 10 * time.Second

// NewServerRunOptions returns the ServerRunOptions with the default values.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/cmd/server/start.go: NewWardleServerOptions
// metrics-server: cmd/metrics-server/app/options/options.go: NewOptions
func NewServerRunOptions() *ServerRunOptions {
	registry := basecompatibility.NewComponentGlobalsRegistry()
	utilruntime.Must(registry.Register(basecompatibility.DefaultKubeComponent,
		utilcompatibility.DefaultBuildEffectiveVersion(), utilfeature.DefaultMutableFeatureGate))

	recommended := genericoptions.NewRecommendedOptions("", nil)
	recommended.Etcd = nil
	recommended.Admission = nil
	recommended.CoreAPI = nil
	recommended.EgressSelector = nil
	recommended.Audit = nil
	recommended.Traces = nil
	recommended.Features.EnablePriorityAndFairness = false
	recommended.Features.EnableProfiling = false
	recommended.Features.EnableContentionProfiling = false
	recommended.SecureServing.BindPort = defaultSecurePort
	recommended.SecureServing.Required = true
	recommended.Authorization.AlwaysAllowPaths = append(recommended.Authorization.AlwaysAllowPaths, preflight.Path)

	return &ServerRunOptions{
		GenericServerRunOptions: genericoptions.NewServerRunOptionsForComponent(basecompatibility.DefaultKubeComponent,
			registry),
		RecommendedOptions: recommended,
		Logs:               logsapi.NewLoggingConfiguration(),
		Audit:              genericoptions.NewAuditOptions(),
		MongoDBTimeout:     defaultMongoDBTimeout,
		GRPC:               options.NewSecureServingOptions(),
		KubeAPIQPS:         defaultKubeAPIQPS,
		KubeAPIBurst:       defaultKubeAPIBurst,
		TokenAudience:      DefaultTokenAudience,
		TokenCacheSize:     defaultTokenCacheSize,
		AuthReviewQPS:      defaultAuthReviewQPS,
		AuthReviewBurst:    defaultAuthReviewBurst,
		MaxCallsInFlight:   grpcratelimit.DefaultMaxCallsInFlight,
		PrimaryLimits:      grpcratelimit.DefaultPrimaryLimits,
		SecondaryLimits:    grpcratelimit.DefaultSecondaryLimits,
	}
}

// Flags returns the flags of the apiserver, in named sections.
// metrics-server: cmd/metrics-server/app/options/options.go: Options.Flags
func (s *ServerRunOptions) Flags() (fss cliflag.NamedFlagSets) {
	s.GenericServerRunOptions.AddUniversalFlags(fss.FlagSet("generic"))
	s.RecommendedOptions.SecureServing.AddFlags(fss.FlagSet("secure serving"))
	s.RecommendedOptions.Authentication.AddFlags(fss.FlagSet("authentication"))
	s.RecommendedOptions.Authorization.AddFlags(fss.FlagSet("authorization"))
	logsapi.AddFlags(s.Logs, fss.FlagSet("logs"))
	fss.FlagSet("mongodb").StringVar(&s.MongoDBURIFile, "mongodb-uri-file", s.MongoDBURIFile,
		"Set the file with the connection string of MongoDB, and turn on the MongoDB mode.")
	fss.FlagSet("mongodb").StringVar(&s.MongoDBDatabase, "mongodb-database", s.MongoDBDatabase,
		"Set the database of the apiserver in MongoDB.")
	fss.FlagSet("mongodb").DurationVar(&s.MongoDBTimeout, "mongodb-timeout", s.MongoDBTimeout,
		"Set the longest time of one operation on MongoDB.")
	fss.FlagSet("mongodb").StringVar(&s.MongoDBCAFile, "mongodb-ca-file", s.MongoDBCAFile,
		"Set the file of the CA certificates of the server certificate of MongoDB.")
	fss.FlagSet("mongodb").StringVar(&s.MongoDBCertFile, "mongodb-cert-file", s.MongoDBCertFile,
		"Set the file of the client certificate of the apiserver for MongoDB.")
	fss.FlagSet("mongodb").StringVar(&s.MongoDBKeyFile, "mongodb-key-file", s.MongoDBKeyFile,
		"Set the file of the key of the client certificate for MongoDB.")

	s.GRPC.AddFlags(fss.FlagSet("grpc serving"))
	s.addAuthFlags(fss.FlagSet("grpc authentication"))
	s.addLimitFlags(fss.FlagSet("grpc rate limits"))
	s.addKubeFlags(fss.FlagSet("kubernetes"))
	s.addHistoryFlags(fss.FlagSet("history"))
	s.addOverrideFlags(fss.FlagSet("overrides"))
	s.addPreflightFlags(fss.FlagSet("preflight"))
	fss.FlagSet("tracing").StringVar(&s.TracingConfigFile, "tracing-config-file", s.TracingConfigFile,
		"Set the file of the tracing configuration: a TracingConfiguration of apiserver.config.k8s.io/v1.")
	fss.FlagSet("audit").StringVar(&s.Audit.PolicyFile, "audit-policy-file", s.Audit.PolicyFile,
		"Set the file of the audit policy: a Policy of audit.k8s.io/v1.")
	fss.FlagSet("audit").StringVar(&s.Audit.LogOptions.Path, "audit-log-path", s.Audit.LogOptions.Path,
		"Set the file of the audit events, as JSON lines, or - for the standard output.")
	fss.FlagSet("audit").IntVar(&s.Audit.LogOptions.MaxSize, "audit-log-maxsize", s.Audit.LogOptions.MaxSize,
		"Set the largest size in megabytes of the audit file before its rotation, or 0 for no rotation.")
	fss.FlagSet("audit").IntVar(&s.Audit.LogOptions.MaxBackups, "audit-log-maxbackup", s.Audit.LogOptions.MaxBackups,
		"Set the most rotated audit files to keep, or 0 for no limit.")
	fss.FlagSet("audit").IntVar(&s.Audit.LogOptions.MaxAge, "audit-log-maxage", s.Audit.LogOptions.MaxAge,
		"Set the most days to keep an old audit file, or 0 for no limit.")
	fss.FlagSet("audit").BoolVar(&s.Audit.LogOptions.Compress, "audit-log-compress", s.Audit.LogOptions.Compress,
		"Compress the rotated audit files with gzip.")

	return fss
}

// addAuthFlags adds the flags of the authentication and of the authorization of the incident gRPC API to fs.
func (s *ServerRunOptions) addAuthFlags(fs *pflag.FlagSet) {
	fs.StringVar(&s.TokenAudience, "grpc-token-audience", s.TokenAudience,
		"Set the audience of the tokens of the callers of the incident gRPC API.")
	fs.StringVar(&s.AuthorizationNamespace, "grpc-authorization-namespace", s.AuthorizationNamespace,
		"Set the namespace of the Roles and the RoleBindings of the callers of the incident gRPC API.")
	fs.StringVar(&s.IncidentControllerServiceAccount, "incident-controller-service-account",
		s.IncidentControllerServiceAccount, "Set the service account, as <namespace>:<name>, of the incident "+
			"controller, the one other writer of the spec of an Incident.")
	fs.IntVar(&s.TokenCacheSize, "grpc-token-cache-size", s.TokenCacheSize,
		"Set the number of TokenReview results that the apiserver keeps.")
	fs.Float32Var(&s.AuthReviewQPS, "grpc-auth-review-qps", s.AuthReviewQPS,
		"Set the QPS of the client of the TokenReviews and the SubjectAccessReviews.")
	fs.IntVar(&s.AuthReviewBurst, "grpc-auth-review-burst", s.AuthReviewBurst,
		"Set the burst of the client of the TokenReviews and the SubjectAccessReviews.")
}

// addLimitFlags adds the flags of the limit of calls in flight and of the rate limits of the incident gRPC API to fs.
func (s *ServerRunOptions) addLimitFlags(fs *pflag.FlagSet) {
	fs.IntVar(&s.MaxCallsInFlight, "grpc-max-calls-in-flight", s.MaxCallsInFlight,
		"Set the most calls of the incident gRPC API that the apiserver runs at one time.")
	fs.BoolVar(&s.PrimaryLimits.Enabled, "grpc-primary-rate-limit-enabled", s.PrimaryLimits.Enabled,
		"Turn on the primary rate limit of the incident gRPC API.")
	fs.Float64Var(&s.PrimaryLimits.PerMinute, "grpc-primary-rate-limit-per-minute", s.PrimaryLimits.PerMinute,
		"Set the primary rate limit: the requests of each node in one minute.")
	fs.IntVar(&s.PrimaryLimits.Burst, "grpc-primary-rate-limit-burst", s.PrimaryLimits.Burst,
		"Set the burst of the primary rate limit: the requests of each node at one time.")
	fs.Float64Var(&s.PrimaryLimits.InfoPerMinute, "grpc-primary-rate-limit-info-per-minute",
		s.PrimaryLimits.InfoPerMinute,
		"Set the INFO tier of the primary rate limit: the INFO requests of each node in one minute.")
	fs.IntVar(&s.PrimaryLimits.InfoBurst, "grpc-primary-rate-limit-info-burst", s.PrimaryLimits.InfoBurst,
		"Set the burst of the INFO tier of the primary rate limit.")
	fs.BoolVar(&s.SecondaryLimits.Enabled, "grpc-secondary-rate-limit-enabled", s.SecondaryLimits.Enabled,
		"Turn on the secondary rate limit of the incident gRPC API.")
	fs.IntVar(&s.SecondaryLimits.Changes, "grpc-secondary-rate-limit-changes", s.SecondaryLimits.Changes,
		"Set the secondary rate limit: the state changes of each impact in one window.")
	fs.DurationVar(&s.SecondaryLimits.Window, "grpc-secondary-rate-limit-window", s.SecondaryLimits.Window,
		"Set the window of the secondary rate limit.")
}

// addKubeFlags adds the flags of the client of the kube-apiserver to fs.
func (s *ServerRunOptions) addKubeFlags(fs *pflag.FlagSet) {
	fs.StringVar(&s.Kubeconfig, "kubeconfig", s.Kubeconfig,
		"Set the path of the kubeconfig file; with no path, use the in-cluster configuration.")
	fs.Float32Var(&s.KubeAPIQPS, "kube-api-qps", s.KubeAPIQPS,
		"Set the QPS of the client of the incident service to the kube-apiserver.")
	fs.IntVar(&s.KubeAPIBurst, "kube-api-burst", s.KubeAPIBurst,
		"Set the burst of the client of the incident service to the kube-apiserver.")
}

// addPreflightFlags adds the flags of the preflight webhook to fs.
func (s *ServerRunOptions) addPreflightFlags(fs *pflag.FlagSet) {
	fs.StringSliceVar(&s.ValidationTestDirs, "validation-test-dirs", s.ValidationTestDirs,
		"Set the folders of the ValidationTests, with the YAML of one ValidationTest in each file.")
	fs.StringVar(&s.PreflightWebhookTemplate, "preflight-webhook-template", s.PreflightWebhookTemplate,
		"Set the file of the entry template of the preflight webhook: a MutatingWebhookConfiguration with one webhook.")
	fs.StringVar(&s.IncidentRelaySocket, "incident-relay-socket", s.IncidentRelaySocket,
		"Set the unix socket of the incident relay of the node-agent, which each preflight check gets.")
}

// addHistoryFlags adds the flags of the history to fs.
func (s *ServerRunOptions) addHistoryFlags(fs *pflag.FlagSet) {
	fs.BoolVar(&s.HistoryEnabled, "history-enabled", s.HistoryEnabled,
		"Create an IncidentReport for each incident that the incident service receives.")
}

// addOverrideFlags adds the flags of the override rules of the incident service to fs.
func (s *ServerRunOptions) addOverrideFlags(fs *pflag.FlagSet) {
	fs.StringVar(&s.OverrideConfig, "override-config", s.OverrideConfig,
		"Set the YAML file of the OverrideConfiguration of the incident service.")
}
