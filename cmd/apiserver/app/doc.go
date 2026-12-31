// Package app makes the apiserver command, the front door of the pipeline. Each replica serves the same APIs, keeps no
// state that another replica needs, and runs no controller.
//
// A tap handle limits the gRPC calls in flight before gRPC reads a request. Then the interceptors audit each call,
// authenticate the caller with a TokenReview, and authorize it for its node with SubjectAccessReviews. Last, they
// check each incident and apply rate limits.
//
// At the start, the incident service reads the PipelinePolicies, and the preflight webhook the LifecyclePolicies and
// ValidationTests. The circuit breakers stay with the quarantine stage.
//
// The service reads Node UIDs from a Node metadata cache, never live. A Node that the cache lacks, or has with an old
// UID, gets the refusal of a gone or earlier Node. /readyz waits for the first cache list and the webhook entry.
//
// The service writes custom resource Incidents and IncidentReports through the kube-apiserver. The apiserver serves
// the database objects as an aggregated API server, and the service writes them with the loopback client. In the
// history mode, the database holds only the IncidentReports.
//
// The specs run the apiservers in process: envtest has no aggregator.
package app
