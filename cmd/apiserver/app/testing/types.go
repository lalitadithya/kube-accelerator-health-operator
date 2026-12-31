package testing

import (
	"sync/atomic"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	"k8s.io/utils/clock"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/mongodb/mongodbtest"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/postgresql/postgresqltest"
)

// seedTimeout is the timeout of the client of SeedReports.
const seedTimeout = 10 * time.Second

// The names of the RBAC of the chart, as the tests use them.
const (
	// ServerUser is the user of the apiserver, which sends the TokenReviews and the SubjectAccessReviews.
	ServerUser = "apiserver"
	// ReaderRole is the ClusterRole of the users that read the reports.
	ReaderRole = "apiserver-reader"
	// WriterRole is the ClusterRole of the users that write the reports.
	WriterRole = "apiserver-writer"

	// PreflightConfiguration is the MutatingWebhookConfiguration of the entry of the preflight webhook.
	PreflightConfiguration = "apiserver-preflight"

	// ReporterInfoRole is the Role of the callers that report the INFO incidents of the node of their token.
	ReporterInfoRole = "reporter-incidents-info"
	// ReporterAllRole is the Role of the callers that report the incidents of the node of their token.
	ReporterAllRole = "reporter-incidents-all"
	// AdminAllRole is the Role of the callers that report the incidents of each node.
	AdminAllRole = "admin-incidents-all"

	// incidentServiceRole is the ClusterRole of the incident service, and the name of its binding.
	incidentServiceRole = "apiserver-incident-service"
	// preflightRole is the ClusterRole of the preflight webhook, and the name of its binding.
	preflightRole = "apiserver-preflight"
)

// The waits of the helpers.
const (
	// pollInterval is the time between two checks.
	pollInterval = 100 * time.Millisecond
	// pollTimeout is the longest wait.
	pollTimeout = 30 * time.Second
)

// IncidentRelaySocket is the socket of the incident relay of the checks of a test server, if no flag sets one.
const IncidentRelaySocket = "/var/run/accelerator-health/incident-service.sock"

// The verbs of the rules of the chart.
const (
	// verbGet is the verb of the reads of one object.
	verbGet = "get"
	// verbList is the verb of the reads of a list.
	verbList = "list"
	// verbWatch is the verb of the watches.
	verbWatch = "watch"
	// verbCreate is the verb of the creates.
	verbCreate = "create"
	// verbPatch is the verb of the patches.
	verbPatch = "patch"
)

// Options are the options of a TestServer that are not flags of the command.
type Options struct {
	// Clock gives the creation time of a report and its age in the table of kubectl, or nil for the real clock.
	Clock clock.PassiveClock

	// MongoDB is the replica set of the database, or nil. With no flag of the storages, the resources live in it.
	MongoDB *mongodbtest.Server

	// PostgreSQL is the server of the database of the reports, or nil. With no database, the resources are CRDs.
	PostgreSQL *postgresqltest.Server

	// Full runs the whole apiserver as its command does, with the gRPC server of the incident service.
	Full bool

	// PreflightTemplate returns the entry template of the preflight webhook at url, or is nil for no template.
	PreflightTemplate func(url string) *admissionregistrationv1.MutatingWebhookConfiguration

	// DatabaseProbePeriod is the time between two reads of the database for /readyz, or zero for the default.
	DatabaseProbePeriod time.Duration

	// Reviews counts the SubjectAccessReviews of the authorization of the requests of the API, or is nil.
	Reviews *atomic.Int32
}
