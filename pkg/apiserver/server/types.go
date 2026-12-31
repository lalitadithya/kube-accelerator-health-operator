package server

import (
	"time"

	"k8s.io/apiserver/pkg/audit"
	"k8s.io/apiserver/pkg/registry/generic"
	"k8s.io/utils/clock"
)

// DefaultDatabaseProbePeriod is the time between two reads of the database for /readyz, and the timeout of a read.
const DefaultDatabaseProbePeriod = 10 * time.Second

// databaseProbeFailures is the number of the failed reads in a row that fail /readyz: a grace for a short failover.
const databaseProbeFailures = 3

// stopHook is the name of the pre-shutdown hook that stops the gRPC server.
const stopHook = "stop-grpc-server"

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

	// IncidentController is the agent of the incident controller as namespace/name: the service account of its writes.
	IncidentController string

	// IncidentControllerUser is the username of the service account of the incident controller, or empty with none.
	IncidentControllerUser string

	// AuditPolicy decides the level of the audit event of each call of the incident gRPC API, or is nil for no audit.
	AuditPolicy audit.PolicyRuleEvaluator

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
