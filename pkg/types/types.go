package types

import "time"

// The names of the controllers in --controllers, the logs and the metrics, and as the field managers of their writes.
const (
	// QuarantineController is the name of the quarantine controller.
	QuarantineController = "quarantine"
	// DrainerController is the name of the drainer.
	DrainerController = "drainer"
	// LogCollectorController is the name of the logcollector controller.
	LogCollectorController = "logcollector"
	// RemediationController is the name of the remediation controller.
	RemediationController = "remediation"
	// ValidationController is the name of the validation controller.
	ValidationController = "validation"
	// NewNodeController is the name of the newnode controller.
	NewNodeController = "newnode"
	// NewNodeGateController is the name of the newnodegate controller.
	NewNodeGateController = "newnodegate"
	// PreflightController is the name of the preflight controller.
	PreflightController = "preflight"
	// IncidentController is the name of the incident controller.
	IncidentController = "incident"
	// IncidentReportController is the name of the incidentreport controller.
	IncidentReportController = "incidentreport"
)

// IncidentService names the incident service: the field manager of its writes, and its stage in the rule set metrics.
const IncidentService = "incident-service"

// The names of the metrics.
const (
	// MetricsNamespace is the namespace of the metrics.
	MetricsNamespace = "accelerator_health"
	// MetricsSubsystemIncidentService is the subsystem of the metrics of the incident service and its override rules.
	MetricsSubsystemIncidentService = "incident_service"
	// MetricsSubsystemGRPC is the subsystem of the metrics of the authentication and the rate limits of the gRPC API.
	MetricsSubsystemGRPC = "grpc"
	// MetricsSubsystemStorage is the subsystem of the metrics of the storage.
	MetricsSubsystemStorage = "storage"
	// MetricsLabelResource is the label of the resource.
	MetricsLabelResource = "resource"
	// MetricsLabelStage is the label of the stage, and the key of the stage in the logs and the spans.
	MetricsLabelStage = "stage"
	// MetricsLabelReason is the label of the reason.
	MetricsLabelReason = "reason"
	// MetricsValueTooOld is a read or a watch of a revision that the store does not keep.
	MetricsValueTooOld = "too_old"
	// MetricsValueOpenFailed is a watch of the database that did not open.
	MetricsValueOpenFailed = "open_failed"
)

// The results in the labels of the metrics.
// NVSentinel: lifecycle-manager/pkg/metrics/metrics.go: StatusSuccess
const (
	// MetricsValueSuccess is the result of a success.
	MetricsValueSuccess = "success"
	// MetricsValueFailure is the result of a failure.
	MetricsValueFailure = "failure"
)

// The suffixes of the names of the tables of PostgreSQL and of the collections of MongoDB, after the resource.
const (
	// MetaSuffix ends the name of the table or the collection of the revision counter.
	MetaSuffix = "_meta"
	// ObjectsSuffix ends the name of the table or the collection of the current entries.
	ObjectsSuffix = "_objects"
)

// DatabaseClientName is the name of the clients of the apiserver in PostgreSQL, MongoDB and Valkey.
const DatabaseClientName = "kube-accelerator-health-apiserver"

// MongoDBIDField is the field of the ID of a MongoDB document, and of the configuration of a replica set.
const MongoDBIDField = "_id"

// PostgreSQLSSLModeDisable is the sslmode of PostgreSQL with no TLS, which uses no TLS file.
const PostgreSQLSSLModeDisable = "disable"

// MaxListLimit is the largest page that a store reads when a selector drops objects.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: maxLimit
const MaxListLimit = 10000

// The test containers of PostgreSQL, MongoDB and Valkey.
const (
	// DockerCLI is the name of the docker CLI in the PATH.
	DockerCLI = "docker"
	// ContainerTLSMount is the folder of the TLS files in a container of PostgreSQL or Valkey.
	ContainerTLSMount = "/tls"
	// ContainerTLSCAFile is the CA certificate of the server and of the clients.
	ContainerTLSCAFile = "ca.crt"
	// ContainerTLSCertFile is the certificate of the server.
	ContainerTLSCertFile = "server.crt"
	// ContainerTLSKeyFile is the key of the certificate of the server.
	ContainerTLSKeyFile = "server.key"
	// ContainerPollInterval is the time between two checks of a wait.
	ContainerPollInterval = 100 * time.Millisecond
	// ContainerStartTimeout is the longest wait for the server of a new container.
	ContainerStartTimeout = time.Minute
	// ContainerStopTimeout is the longest wait for the end of a container.
	ContainerStopTimeout = time.Minute
)

// The authorization of a call of the incident gRPC API, as its SubjectAccessReviews and its audit events name it.
const (
	// ReportVerb is the verb of a call.
	ReportVerb = "report"
	// IncidentsResource is the resource of the subresources that allow a call.
	IncidentsResource = "incidents"
)

// Subresource is a subresource of incidents that a Role of the callers allows with the verb report.
type Subresource string

// The subresources of incidents of the Roles of the callers.
const (
	// SubresourceSelfInfo allows the INFO incidents of the node of the token.
	SubresourceSelfInfo Subresource = "self-info"
	// SubresourceSelfAll allows the incidents of each status of the node of the token.
	SubresourceSelfAll Subresource = "self-all"
	// SubresourceAnyAll allows the incidents of each status of each node.
	SubresourceAnyAll Subresource = "any-all"
)

// The caches of the authentication and the authorization of the incident gRPC API: the verdicts and the answers.
const (
	// AuthCacheEntries is the number of the entries of each cache, so that its memory has a limit.
	// NVSentinel: commons/pkg/grpcauth/cache.go: cacheMaxEntries
	AuthCacheEntries = 4096
	// AuthAllowedTTL is the time that a cache keeps an accepted token or an allowed answer.
	// NVSentinel: commons/pkg/grpcauth/cache.go: cacheTTL
	AuthAllowedTTL = 2 * time.Minute
	// AuthDeniedTTL is the time that a cache keeps a refused token or a denied answer.
	// Kubernetes: pkg/kubeapiserver/options/authorization.go: NewBuiltInAuthorizationOptions
	AuthDeniedTTL = 30 * time.Second
)

// DefaultTokenAudience is the default audience of the tokens of the callers of the incident gRPC API.
const DefaultTokenAudience = "incident-service.accelerator-health.node.x-k8s.io"

// ReleaseNamespace is the namespace of the release of the chart in the specs and in the end-to-end tests.
const ReleaseNamespace = "kube-accelerator-health-operator"

// ClusterRoleKind is the kind of a ClusterRole, as the role reference of a binding names it.
const ClusterRoleKind = "ClusterRole"

// ControllerManagerLease is the default name of the lease of the leader election of the controller-manager.
const ControllerManagerLease = "controller-manager"

// ResourceSliceNodeIndex is the field index of the ResourceSlices by the name of their node.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: resourceSliceNodeNameField
const ResourceSliceNodeIndex = "spec.nodeName"

// MetadataSegment is the path segment of the metadata of a Node.
// NVSentinel: commons/pkg/nodecache/keys.go: metadataSegment
const MetadataSegment = "metadata"

// The path segments of the status of a Node.
const (
	// StatusSegment is the path segment of the status of a Node.
	StatusSegment = "status"
	// ConditionsSegment is the path segment of the conditions in the status of a Node.
	ConditionsSegment = "conditions"
)

// RequestState is the state of a RemediationRequest or of a ValidationRequest of the remediation stage.
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRState
type RequestState string

// The states of a request.
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRStateInProgress
const (
	// RequestStateInProgress is the state of a request that did not end.
	RequestStateInProgress RequestState = "InProgress"
	// RequestStateSucceeded is the state of a request that succeeded.
	RequestStateSucceeded RequestState = "Succeeded"
	// RequestStateFailed is the state of a request that failed.
	RequestStateFailed RequestState = "Failed"
)
