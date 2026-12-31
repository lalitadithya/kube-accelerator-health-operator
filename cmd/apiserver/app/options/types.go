package options

import (
	"time"

	tracingapi "k8s.io/component-base/tracing/api/v1"
)

// completedOptions is a private wrapper, so that Complete runs before Run.
type completedOptions struct {
	*ServerRunOptions

	// Tracing is the configuration of --tracing-config-file, or nil with no file.
	Tracing *tracingapi.TracingConfiguration
}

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

// The places of the Incidents and of the IncidentReports.
const (
	// StorageCRD keeps the resource as custom resources of the kube-apiserver.
	StorageCRD = "crd"
	// StorageDatabase keeps the resource in the database, and the apiserver serves it in its API group.
	StorageDatabase = "database"
)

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

// DefaultHistoryRetention is the default of HistoryRetention: one week.
const DefaultHistoryRetention = 7 * 24 * time.Hour

// maxDatabaseName is the longest name of a database of MongoDB, in bytes.
const maxDatabaseName = 63

// maxSchemaName is the longest name of a schema of PostgreSQL, in bytes.
const maxSchemaName = 63
