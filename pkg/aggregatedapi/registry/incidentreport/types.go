package incidentreport

// DefaultMaxWatches is the default of the most watches of the reports that a replica serves at one time.
const DefaultMaxWatches = 10

// MaxListLimit is the largest page of a list of the reports, and the most reports of a list with no limit.
const MaxListLimit = 1000

// retryAfterSeconds is the Retry-After of a watch over the limit, in seconds.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/server/filters/maxinflight.go: retryAfter
const retryAfterSeconds = 1

// stringColumn is the type of each column of the table: kubectl prints the age as the server sends it.
const stringColumn = "string"
