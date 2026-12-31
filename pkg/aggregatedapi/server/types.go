package server

import (
	"time"

	"k8s.io/apiserver/pkg/registry/generic"
	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/utils/clock"
)

// Server is the aggregated API server: the generic API server of k8s.io/apiserver.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: WardleServer
type Server struct {
	// GenericAPIServer serves the API group, the webhook and the health endpoints.
	GenericAPIServer *genericapiserver.GenericAPIServer
}

// DefaultDatabaseProbePeriod is the time between two reads of the database for /readyz, and the timeout of a read.
const DefaultDatabaseProbePeriod = 10 * time.Second

// databaseProbeFailures is the number of the failed reads in a row that fail /readyz: a grace for a short failover.
const databaseProbeFailures = 3

// ExtraConfig is the configuration of the apiserver that the generic server does not have.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: ExtraConfig
type ExtraConfig struct {
	// IncidentStorage gives the storage of the Incidents and their status in the database, or nil to serve none.
	IncidentStorage generic.StorageDecorator

	// ReportStorage gives the storage of the IncidentReports in the database, the history, or nil to serve none.
	ReportStorage generic.StorageDecorator

	// Clock gives the creation time of a report, and its age in the table of kubectl.
	Clock clock.PassiveClock

	// Disconnect closes the connections that the storages share, after the storages close.
	Disconnect func()

	// ShutdownStorage starts the shutdown of the writes of the storages, at the start of the shutdown of the server.
	ShutdownStorage func()

	// HistoryMaxWatches is the most watches of the IncidentReports that the server serves at one time.
	HistoryMaxWatches int

	// DatabaseProbePeriod is the time between two reads of the database for /readyz, with a storage.
	DatabaseProbePeriod time.Duration
}

// storageShutdownHook is the name of the pre-shutdown hook that starts the shutdown of the writes of the storages.
const storageShutdownHook = "shut-down-storage-writes"

// countMetricPollPeriod is the period of the count of the objects of each resource.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/server/options/etcd.go: NewEtcdOptions
const countMetricPollPeriod = time.Minute

// CompletedConfig is the Config after Complete.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: CompletedConfig
type CompletedConfig struct {
	// completedConfig is private, so that a CompletedConfig comes only from Complete.
	*completedConfig
}

// databaseProbeHook is the name of the post-start hook that starts the reads of the database for /readyz.
const databaseProbeHook = "start-storage-database-probe"
