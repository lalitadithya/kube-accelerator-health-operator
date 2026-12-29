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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/registry/incidentreport"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/groupcommit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/postgresql"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/preflight"
)

// DefaultTokenAudience is the default audience of the tokens of the callers of the incident gRPC API.
const DefaultTokenAudience = "incident-service.accelerator-health.node.x-k8s.io"

// defaultTokenCacheSize is the default number of TokenReview results that the apiserver keeps.
const defaultTokenCacheSize = 16384

// The defaults of the rate limit of the client of the reviews of each replica: 7 times the values of the trace line.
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

// defaultSecurePort is the default port of the API.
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

	// MongoDBURIFile is the file with the connection string of MongoDB, which selects MongoDB as the database.
	MongoDBURIFile string

	// MongoDBDatabase is the database of the apiserver in MongoDB.
	MongoDBDatabase string

	// MongoDBTimeout is the longest time of one operation on MongoDB, with its retries.
	MongoDBTimeout time.Duration

	// MongoDBStartTimeout is the longest time of the pings of the primary of MongoDB at the start.
	MongoDBStartTimeout time.Duration

	// MongoDBCAFile is the file of the CA certificates of the server certificate of MongoDB.
	MongoDBCAFile string

	// MongoDBCertFile is the file of the client certificate of the apiserver for MongoDB.
	MongoDBCertFile string

	// MongoDBKeyFile is the file of the key of the client certificate for MongoDB.
	MongoDBKeyFile string

	// MongoDBGroupMaxWrites is the most writes of a group that commits in one transaction of MongoDB.
	MongoDBGroupMaxWrites int

	// MongoDBGroupMaxBytes is the most bytes of the values of a group that commits in one transaction of MongoDB.
	MongoDBGroupMaxBytes int

	// ValkeyAddress is the host and the port of the Valkey of the lock of the groups of MongoDB, or empty for no lock.
	ValkeyAddress string

	// ValkeyPasswordFile is the file with the password of Valkey.
	ValkeyPasswordFile string

	// ValkeyCAFile is the file of the CA certificates of the certificate of Valkey, for TLS.
	ValkeyCAFile string

	// ValkeyLockTTL is the longest hold of the lock of a group of writes.
	ValkeyLockTTL time.Duration

	// PostgreSQLURIFile is the file with the connection string of PostgreSQL, which selects PostgreSQL as the database.
	PostgreSQLURIFile string

	// PostgreSQLSchema is the schema of the apiserver in PostgreSQL.
	PostgreSQLSchema string

	// PostgreSQLSSLMode is the sslmode of the connections to PostgreSQL.
	PostgreSQLSSLMode string

	// PostgreSQLTimeout is the longest time of one operation on PostgreSQL.
	PostgreSQLTimeout time.Duration

	// PostgreSQLCAFile is the file of the CA certificates of the server certificate of PostgreSQL.
	PostgreSQLCAFile string

	// PostgreSQLCertFile is the file of the client certificate of the apiserver for PostgreSQL.
	PostgreSQLCertFile string

	// PostgreSQLKeyFile is the file of the key of the client certificate for PostgreSQL.
	PostgreSQLKeyFile string

	// PostgreSQLStatementsFile is the YAML file of the PostgreSQLStatements: the SQL of PostgreSQL.
	PostgreSQLStatementsFile string

	// PostgreSQLConnectTimeout is the longest time of the start of one connection to PostgreSQL.
	PostgreSQLConnectTimeout time.Duration

	// PostgreSQLStartTimeout is the longest time of the tries of the first connection to PostgreSQL at the start.
	PostgreSQLStartTimeout time.Duration

	// PostgreSQLMaxOpenConnections is the most connections of the pool of the connections to PostgreSQL.
	PostgreSQLMaxOpenConnections int

	// PostgreSQLMaxIdleConnections is the most idle connections that the pool keeps.
	PostgreSQLMaxIdleConnections int

	// PostgreSQLConnectionLifetime is the longest life of a connection of the pool.
	PostgreSQLConnectionLifetime time.Duration

	// PostgreSQLGroupMaxWrites is the most writes of a group that commits in one transaction of PostgreSQL.
	PostgreSQLGroupMaxWrites int

	// PostgreSQLGroupMaxBytes is the most bytes of the values of a group that commits in one transaction of PostgreSQL.
	PostgreSQLGroupMaxBytes int

	// GRPC holds the options of the gRPC server of the incident service.
	GRPC *options.SecureServingOptions

	// Kubeconfig is the kubeconfig file of the cluster, or empty for the in-cluster configuration.
	Kubeconfig string
	// KubeAPIQPS is the QPS of the client of the incident service to the kube-apiserver.
	KubeAPIQPS float32
	// KubeAPIBurst is the burst of the client of the incident service to the kube-apiserver.
	KubeAPIBurst int

	// IncidentsStorage is where the Incidents live: StorageCRD or StorageDatabase.
	IncidentsStorage string

	// HistoryEnabled makes the incident service create an IncidentReport for each incident.
	HistoryEnabled bool

	// HistoryStorage is where the IncidentReports live: StorageCRD or StorageDatabase.
	HistoryStorage string

	// IncidentWebhookEnabled serves the webhook of the custom resources, after a SelfSubjectReview at the start.
	IncidentWebhookEnabled bool

	// HistoryMaxWatches is the most watches of the IncidentReports that each replica serves at one time.
	HistoryMaxWatches int

	// HistoryRetention is the age after which the database deletes an IncidentReport.
	HistoryRetention time.Duration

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

	// Audit holds the audit policy and the audit log of the incident gRPC API, and of the API of the database.
	Audit *genericoptions.AuditOptions

	// ValidationTestDirs are the folders of the files of the ValidationTests, with one ValidationTest in each file.
	ValidationTestDirs []string
	// PreflightWebhookTemplate is the file of the entry template of the preflight webhook, or empty for no entry.
	PreflightWebhookTemplate string
	// IncidentRelaySocket is the unix socket of the incident relay of the node-agent, which each preflight check gets.
	IncidentRelaySocket string
}

// The places of the Incidents and of the IncidentReports.
const (
	// StorageCRD keeps the resource as custom resources of the kube-apiserver.
	StorageCRD = "crd"
	// StorageDatabase keeps the resource in the database, and the apiserver serves it in its API group.
	StorageDatabase = "database"
)

// storages are the values of --incidents-storage and --history-storage.
var storages = []string{StorageCRD, StorageDatabase}

// MongoDB reports whether the database of the apiserver is MongoDB: it has a file of the connection string of MongoDB.
func (s *ServerRunOptions) MongoDB() bool {
	return s.MongoDBURIFile != ""
}

// PostgreSQL reports whether the database of the apiserver is PostgreSQL: it has a file of the connection string.
func (s *ServerRunOptions) PostgreSQL() bool {
	return s.PostgreSQLURIFile != ""
}

// Database reports whether the apiserver has a database, and serves the resources of the database in its API group.
func (s *ServerRunOptions) Database() bool {
	return s.MongoDB() || s.PostgreSQL()
}

// IncidentsInDatabase reports whether the Incidents live in the database of the apiserver.
func (s *ServerRunOptions) IncidentsInDatabase() bool {
	return s.IncidentsStorage == StorageDatabase
}

// ReportsInDatabase reports whether the IncidentReports live in the database of the apiserver.
func (s *ServerRunOptions) ReportsInDatabase() bool {
	return s.HistoryStorage == StorageDatabase
}

// The defaults of the timeouts of the databases.
const (
	// defaultMongoDBTimeout is the default of MongoDBTimeout.
	defaultMongoDBTimeout = 10 * time.Second

	// defaultMongoDBStartTimeout is the default of MongoDBStartTimeout: longer than an election of a primary.
	defaultMongoDBStartTimeout = 2 * time.Minute

	// defaultValkeyLockTTL is the default of ValkeyLockTTL.
	defaultValkeyLockTTL = time.Second

	// defaultPostgreSQLTimeout is the default of PostgreSQLTimeout.
	defaultPostgreSQLTimeout = 10 * time.Second

	// defaultPostgreSQLConnectTimeout is the default of PostgreSQLConnectTimeout, near the 2 to 4 seconds of a failover.
	defaultPostgreSQLConnectTimeout = 3 * time.Second

	// defaultPostgreSQLStartTimeout is the default of PostgreSQLStartTimeout: longer than a failover.
	defaultPostgreSQLStartTimeout = 2 * time.Minute
)

// DefaultHistoryRetention is the default of HistoryRetention: four weeks.
const DefaultHistoryRetention = 4 * 7 * 24 * time.Hour

// NewServerRunOptions returns the ServerRunOptions with the default values.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/cmd/server/start.go: NewWardleServerOptions
// metrics-server: cmd/metrics-server/app/options/options.go: NewOptions
func NewServerRunOptions() *ServerRunOptions {
	registry := basecompatibility.NewComponentGlobalsRegistry()
	utilruntime.Must(registry.Register(
		basecompatibility.DefaultKubeComponent,
		utilcompatibility.DefaultBuildEffectiveVersion(),
		utilfeature.DefaultMutableFeatureGate,
	))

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
		GenericServerRunOptions: genericoptions.NewServerRunOptionsForComponent(
			basecompatibility.DefaultKubeComponent,
			registry,
		),
		RecommendedOptions: recommended,
		Logs:               logsapi.NewLoggingConfiguration(),
		Audit:              genericoptions.NewAuditOptions(),
		MongoDBTimeout:     defaultMongoDBTimeout,
		PostgreSQLTimeout:  defaultPostgreSQLTimeout,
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
		IncidentsStorage:   StorageCRD,
		HistoryStorage:     StorageCRD,
		HistoryMaxWatches:  incidentreport.DefaultMaxWatches,
		HistoryRetention:   DefaultHistoryRetention,

		MongoDBStartTimeout:   defaultMongoDBStartTimeout,
		MongoDBGroupMaxWrites: groupcommit.DefaultMaxWrites,
		MongoDBGroupMaxBytes:  groupcommit.DefaultMaxBytes,
		ValkeyLockTTL:         defaultValkeyLockTTL,

		PostgreSQLConnectTimeout:     defaultPostgreSQLConnectTimeout,
		PostgreSQLStartTimeout:       defaultPostgreSQLStartTimeout,
		PostgreSQLMaxOpenConnections: postgresql.DefaultMaxOpenConnections,
		PostgreSQLMaxIdleConnections: postgresql.DefaultMaxIdleConnections,
		PostgreSQLConnectionLifetime: postgresql.DefaultConnectionLifetime,
		PostgreSQLGroupMaxWrites:     groupcommit.DefaultMaxWrites,
		PostgreSQLGroupMaxBytes:      groupcommit.DefaultMaxBytes,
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
	s.addMongoDBFlags(fss.FlagSet("mongodb"))
	s.addValkeyLockFlags(fss.FlagSet("valkey lock"))
	s.addPostgreSQLFlags(fss.FlagSet("postgresql"))

	s.GRPC.AddFlags(fss.FlagSet("grpc serving"))
	s.addAuthFlags(fss.FlagSet("grpc authentication"))
	s.addLimitFlags(fss.FlagSet("grpc rate limits"))
	s.addKubeFlags(fss.FlagSet("kubernetes"))
	s.addIncidentsFlags(fss.FlagSet("incidents"))
	s.addHistoryFlags(fss.FlagSet("history"))
	s.addOverrideFlags(fss.FlagSet("overrides"))
	s.addPreflightFlags(fss.FlagSet("preflight"))
	s.addIncidentWebhookFlags(fss.FlagSet("incident webhook"))
	s.addTracingFlags(fss.FlagSet("tracing"))
	s.addAuditFlags(fss.FlagSet("audit"))

	return fss
}

// addMongoDBFlags adds the flags of MongoDB to fs.
func (s *ServerRunOptions) addMongoDBFlags(fs *pflag.FlagSet) {
	fs.StringVar(
		&s.MongoDBURIFile,
		"mongodb-uri-file",
		s.MongoDBURIFile,
		"Set the file with the connection string of MongoDB, the database of the apiserver.",
	)
	fs.StringVar(
		&s.MongoDBDatabase,
		"mongodb-database",
		s.MongoDBDatabase,
		"Set the database of the apiserver in MongoDB.",
	)
	fs.DurationVar(
		&s.MongoDBTimeout,
		"mongodb-timeout",
		s.MongoDBTimeout,
		"Set the longest time of one operation on MongoDB.",
	)
	fs.DurationVar(
		&s.MongoDBStartTimeout,
		"mongodb-start-timeout",
		s.MongoDBStartTimeout,
		"Set the longest time of the pings of the primary of MongoDB at the start, or 0s for one ping.",
	)
	fs.StringVar(
		&s.MongoDBCAFile,
		"mongodb-ca-file",
		s.MongoDBCAFile,
		"Set the file of the CA certificates of the server certificate of MongoDB.",
	)
	fs.StringVar(
		&s.MongoDBCertFile,
		"mongodb-cert-file",
		s.MongoDBCertFile,
		"Set the file of the client certificate of the apiserver for MongoDB.",
	)
	fs.StringVar(
		&s.MongoDBKeyFile,
		"mongodb-key-file",
		s.MongoDBKeyFile,
		"Set the file of the key of the client certificate for MongoDB.",
	)
	fs.IntVar(
		&s.MongoDBGroupMaxWrites,
		"mongodb-group-max-writes",
		s.MongoDBGroupMaxWrites,
		"Set the most writes of a group that commits in one transaction of MongoDB.",
	)
	fs.IntVar(
		&s.MongoDBGroupMaxBytes,
		"mongodb-group-max-bytes",
		s.MongoDBGroupMaxBytes,
		"Set the most bytes of the values of a group that commits in one transaction of MongoDB.",
	)
}

// addValkeyLockFlags adds the flags of the lock in Valkey of the groups of writes of MongoDB to fs.
func (s *ServerRunOptions) addValkeyLockFlags(fs *pflag.FlagSet) {
	fs.StringVar(
		&s.ValkeyAddress,
		"valkey-address",
		s.ValkeyAddress,
		"Set the host and the port of the Valkey of the lock of the groups of writes of MongoDB, or empty for no lock.",
	)
	fs.StringVar(
		&s.ValkeyPasswordFile,
		"valkey-password-file",
		s.ValkeyPasswordFile,
		"Set the file with the password of Valkey.",
	)
	fs.StringVar(
		&s.ValkeyCAFile,
		"valkey-ca-file",
		s.ValkeyCAFile,
		"Set the file of the CA certificates of Valkey, and turn on TLS to Valkey.",
	)
	fs.DurationVar(
		&s.ValkeyLockTTL,
		"valkey-lock-ttl",
		s.ValkeyLockTTL,
		"Set the longest hold of the lock of a group of writes.",
	)
}

// addPostgreSQLFlags adds the flags of PostgreSQL to fs.
func (s *ServerRunOptions) addPostgreSQLFlags(fs *pflag.FlagSet) {
	fs.StringVar(
		&s.PostgreSQLURIFile,
		"postgresql-uri-file",
		s.PostgreSQLURIFile,
		"Set the file with the connection string of PostgreSQL, the database of the apiserver.",
	)
	fs.StringVar(
		&s.PostgreSQLSchema,
		"postgresql-schema",
		s.PostgreSQLSchema,
		"Set the schema of the apiserver in PostgreSQL.",
	)
	fs.StringVar(
		&s.PostgreSQLSSLMode,
		"postgresql-sslmode",
		s.PostgreSQLSSLMode,
		"Set the sslmode of the connections to PostgreSQL: disable, allow, prefer, require, verify-ca or verify-full.",
	)
	fs.DurationVar(
		&s.PostgreSQLTimeout,
		"postgresql-timeout",
		s.PostgreSQLTimeout,
		"Set the longest time of one operation on PostgreSQL.",
	)
	fs.StringVar(
		&s.PostgreSQLCAFile,
		"postgresql-ca-file",
		s.PostgreSQLCAFile,
		"Set the file of the CA certificates of the server certificate of PostgreSQL.",
	)
	fs.StringVar(
		&s.PostgreSQLCertFile,
		"postgresql-cert-file",
		s.PostgreSQLCertFile,
		"Set the file of the client certificate of the apiserver for PostgreSQL.",
	)
	fs.StringVar(
		&s.PostgreSQLKeyFile,
		"postgresql-key-file",
		s.PostgreSQLKeyFile,
		"Set the file of the key of the client certificate for PostgreSQL.",
	)
	fs.StringVar(
		&s.PostgreSQLStatementsFile,
		"postgresql-statements-file",
		s.PostgreSQLStatementsFile,
		"Set the YAML file of the PostgreSQLStatements: the SQL of PostgreSQL.",
	)
	s.addPostgreSQLPoolFlags(fs)
}

// addPostgreSQLPoolFlags adds the flags of the connections to PostgreSQL to fs: their timeouts and their pool.
func (s *ServerRunOptions) addPostgreSQLPoolFlags(fs *pflag.FlagSet) {
	fs.DurationVar(
		&s.PostgreSQLConnectTimeout,
		"postgresql-connect-timeout",
		s.PostgreSQLConnectTimeout,
		"Set the longest time of the start of one connection to PostgreSQL, in whole seconds.",
	)
	fs.DurationVar(
		&s.PostgreSQLStartTimeout,
		"postgresql-start-timeout",
		s.PostgreSQLStartTimeout,
		"Set the longest time of the tries of the first connection to PostgreSQL at the start, or 0s for one try.",
	)
	fs.IntVar(
		&s.PostgreSQLMaxOpenConnections,
		"postgresql-max-open-connections",
		s.PostgreSQLMaxOpenConnections,
		"Set the most connections of the pool of the connections to PostgreSQL.",
	)
	fs.IntVar(
		&s.PostgreSQLMaxIdleConnections,
		"postgresql-max-idle-connections",
		s.PostgreSQLMaxIdleConnections,
		"Set the most idle connections that the pool of the connections to PostgreSQL keeps.",
	)
	fs.DurationVar(
		&s.PostgreSQLConnectionLifetime,
		"postgresql-connection-lifetime",
		s.PostgreSQLConnectionLifetime,
		"Set the longest life of a connection of the pool of the connections to PostgreSQL.",
	)
	fs.IntVar(
		&s.PostgreSQLGroupMaxWrites,
		"postgresql-group-max-writes",
		s.PostgreSQLGroupMaxWrites,
		"Set the most writes of a group that commits in one transaction of PostgreSQL.",
	)
	fs.IntVar(
		&s.PostgreSQLGroupMaxBytes,
		"postgresql-group-max-bytes",
		s.PostgreSQLGroupMaxBytes,
		"Set the most bytes of the values of a group that commits in one transaction of PostgreSQL.",
	)
}

// addAuthFlags adds the flags of the authentication and of the authorization of the incident gRPC API to fs.
func (s *ServerRunOptions) addAuthFlags(fs *pflag.FlagSet) {
	fs.StringVar(
		&s.TokenAudience,
		"grpc-token-audience",
		s.TokenAudience,
		"Set the audience of the tokens of the callers of the incident gRPC API.",
	)
	fs.StringVar(
		&s.AuthorizationNamespace,
		"grpc-authorization-namespace",
		s.AuthorizationNamespace,
		"Set the namespace of the Roles and the RoleBindings of the callers of the incident gRPC API.",
	)
	fs.StringVar(
		&s.IncidentControllerServiceAccount,
		"incident-controller-service-account",
		s.IncidentControllerServiceAccount,
		"Set the service account, as <namespace>:<name>, of the incident controller.",
	)
	fs.IntVar(
		&s.TokenCacheSize,
		"grpc-token-cache-size",
		s.TokenCacheSize,
		"Set the number of TokenReview results that the apiserver keeps.",
	)
	fs.Float32Var(
		&s.AuthReviewQPS,
		"grpc-auth-review-qps",
		s.AuthReviewQPS,
		"Set the QPS of the client of the TokenReviews and the SubjectAccessReviews.",
	)
	fs.IntVar(
		&s.AuthReviewBurst,
		"grpc-auth-review-burst",
		s.AuthReviewBurst,
		"Set the burst of the client of the TokenReviews and the SubjectAccessReviews.",
	)
}

// addLimitFlags adds the flags of the limit of calls in flight and of the rate limits of the incident gRPC API to fs.
func (s *ServerRunOptions) addLimitFlags(fs *pflag.FlagSet) {
	fs.IntVar(
		&s.MaxCallsInFlight,
		"grpc-max-calls-in-flight",
		s.MaxCallsInFlight,
		"Set the most calls of the incident gRPC API that the apiserver runs at one time.",
	)
	fs.BoolVar(
		&s.PrimaryLimits.Enabled,
		"grpc-primary-rate-limit-enabled",
		s.PrimaryLimits.Enabled,
		"Turn on the primary rate limit of the incident gRPC API.",
	)
	fs.Float64Var(
		&s.PrimaryLimits.PerMinute,
		"grpc-primary-rate-limit-per-minute",
		s.PrimaryLimits.PerMinute,
		"Set the primary rate limit: the requests of each node in one minute.",
	)
	fs.IntVar(
		&s.PrimaryLimits.Burst,
		"grpc-primary-rate-limit-burst",
		s.PrimaryLimits.Burst,
		"Set the burst of the primary rate limit: the requests of each node at one time.",
	)
	fs.Float64Var(
		&s.PrimaryLimits.InfoPerMinute,
		"grpc-primary-rate-limit-info-per-minute",
		s.PrimaryLimits.InfoPerMinute,
		"Set the INFO tier of the primary rate limit: the INFO requests of each node in one minute.",
	)
	fs.IntVar(
		&s.PrimaryLimits.InfoBurst,
		"grpc-primary-rate-limit-info-burst",
		s.PrimaryLimits.InfoBurst,
		"Set the burst of the INFO tier of the primary rate limit.",
	)
	fs.BoolVar(
		&s.SecondaryLimits.Enabled,
		"grpc-secondary-rate-limit-enabled",
		s.SecondaryLimits.Enabled,
		"Turn on the secondary rate limit of the incident gRPC API.",
	)
	fs.IntVar(
		&s.SecondaryLimits.Changes,
		"grpc-secondary-rate-limit-changes",
		s.SecondaryLimits.Changes,
		"Set the secondary rate limit: the state changes of each impact in one window.",
	)
	fs.DurationVar(
		&s.SecondaryLimits.Window,
		"grpc-secondary-rate-limit-window",
		s.SecondaryLimits.Window,
		"Set the window of the secondary rate limit.",
	)
}

// addKubeFlags adds the flags of the client of the kube-apiserver to fs.
func (s *ServerRunOptions) addKubeFlags(fs *pflag.FlagSet) {
	fs.StringVar(
		&s.Kubeconfig,
		"kubeconfig",
		s.Kubeconfig,
		"Set the path of the kubeconfig file; with no path, use the in-cluster configuration.",
	)
	fs.Float32Var(
		&s.KubeAPIQPS,
		"kube-api-qps",
		s.KubeAPIQPS,
		"Set the QPS of the client of the incident service to the kube-apiserver.",
	)
	fs.IntVar(
		&s.KubeAPIBurst,
		"kube-api-burst",
		s.KubeAPIBurst,
		"Set the burst of the client of the incident service to the kube-apiserver.",
	)
}

// addPreflightFlags adds the flags of the preflight webhook to fs.
func (s *ServerRunOptions) addPreflightFlags(fs *pflag.FlagSet) {
	fs.StringSliceVar(
		&s.ValidationTestDirs,
		"validation-test-dirs",
		s.ValidationTestDirs,
		"Set the folders of the ValidationTests, with the YAML of one ValidationTest in each file.",
	)
	fs.StringVar(
		&s.PreflightWebhookTemplate,
		"preflight-webhook-template",
		s.PreflightWebhookTemplate,
		"Set the file of the entry template of the preflight webhook: a MutatingWebhookConfiguration with one webhook.",
	)
	fs.StringVar(
		&s.IncidentRelaySocket,
		"incident-relay-socket",
		s.IncidentRelaySocket,
		"Set the unix socket of the incident relay of the node-agent, which each preflight check gets.",
	)
}

// addIncidentWebhookFlags adds the flag of the webhook of the Incidents to fs.
func (s *ServerRunOptions) addIncidentWebhookFlags(fs *pflag.FlagSet) {
	fs.BoolVar(
		&s.IncidentWebhookEnabled,
		"incident-webhook-enabled",
		s.IncidentWebhookEnabled,
		"Serve the webhook of the Incidents and the IncidentReports that are custom resources at /incidents/validate.",
	)
}

// addIncidentsFlags adds the flag of the place of the Incidents to fs.
func (s *ServerRunOptions) addIncidentsFlags(fs *pflag.FlagSet) {
	fs.StringVar(
		&s.IncidentsStorage,
		"incidents-storage",
		s.IncidentsStorage,
		"Set where the Incidents live: crd for custom resources, or database for the database of the apiserver.",
	)
}

// addHistoryFlags adds the flags of the history to fs.
func (s *ServerRunOptions) addHistoryFlags(fs *pflag.FlagSet) {
	fs.BoolVar(
		&s.HistoryEnabled,
		"history-enabled",
		s.HistoryEnabled,
		"Create an IncidentReport for each incident that the incident service receives.",
	)
	fs.StringVar(
		&s.HistoryStorage,
		"history-storage",
		s.HistoryStorage,
		"Set where the IncidentReports live: crd for custom resources, or database for the database of the apiserver.",
	)
	fs.IntVar(
		&s.HistoryMaxWatches,
		"history-max-watches",
		s.HistoryMaxWatches,
		"Set the most watches of the IncidentReports of the database that the apiserver serves at one time.",
	)
	fs.DurationVar(
		&s.HistoryRetention,
		"history-retention",
		s.HistoryRetention,
		"Set the age after which the database deletes an IncidentReport.",
	)
}

// addOverrideFlags adds the flags of the override rules of the incident service to fs.
func (s *ServerRunOptions) addOverrideFlags(fs *pflag.FlagSet) {
	fs.StringVar(
		&s.OverrideConfig,
		"override-config",
		s.OverrideConfig,
		"Set the YAML file of the OverrideConfiguration of the incident service.",
	)
}

// addTracingFlags adds the flags of the traces to fs.
func (s *ServerRunOptions) addTracingFlags(fs *pflag.FlagSet) {
	fs.StringVar(
		&s.TracingConfigFile,
		"tracing-config-file",
		s.TracingConfigFile,
		"Set the file of the tracing configuration: a TracingConfiguration of apiserver.config.k8s.io/v1.",
	)
}

// addAuditFlags adds the flags of the audit policy and of the audit log to fs.
func (s *ServerRunOptions) addAuditFlags(fs *pflag.FlagSet) {
	fs.StringVar(
		&s.Audit.PolicyFile,
		"audit-policy-file",
		s.Audit.PolicyFile,
		"Set the file of the audit policy: a Policy of audit.k8s.io/v1.",
	)
	fs.StringVar(
		&s.Audit.LogOptions.Path,
		"audit-log-path",
		s.Audit.LogOptions.Path,
		"Set the file of the audit events, as JSON lines, or - for the standard output.",
	)
	fs.IntVar(
		&s.Audit.LogOptions.MaxSize,
		"audit-log-maxsize",
		s.Audit.LogOptions.MaxSize,
		"Set the largest size in megabytes of the audit file before its rotation, or 0 for no rotation.",
	)
	fs.IntVar(
		&s.Audit.LogOptions.MaxBackups,
		"audit-log-maxbackup",
		s.Audit.LogOptions.MaxBackups,
		"Set the most rotated audit files to keep, or 0 for no limit.",
	)
	fs.IntVar(
		&s.Audit.LogOptions.MaxAge,
		"audit-log-maxage",
		s.Audit.LogOptions.MaxAge,
		"Set the most days to keep an old audit file, or 0 for no limit.",
	)
	fs.BoolVar(
		&s.Audit.LogOptions.Compress,
		"audit-log-compress",
		s.Audit.LogOptions.Compress,
		"Compress the rotated audit files with gzip.",
	)
}
