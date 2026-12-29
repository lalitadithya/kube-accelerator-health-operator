// Package app makes the command of the apiserver: the front door of the accelerator health pipeline. Each replica
// serves the same APIs, keeps no state that another replica needs, and runs no controller.
//
// A tap handle limits the gRPC calls in flight before gRPC reads a request. Then the interceptors audit each call,
// authenticate the caller with a TokenReview, and authorize it with SubjectAccessReviews for its node. Last, they check
// each incident and apply the rate limits.
//
// At the start, the incident service reads the PipelinePolicies, and the preflight webhook the LifecyclePolicies and
// the ValidationTests. The circuit breakers stay with the quarantine stage.
//
// The service reads each Node UID from a cache of Node metadata, never live. A Node that the cache does not have, or
// has with an old UID, gets the refusal of a gone or an earlier Node. /readyz waits for the first list of the cache
// and the webhook entry.
//
// The service writes the Incidents and the IncidentReports of custom resources through the kube-apiserver. The
// apiserver serves those of its database as an aggregated API server, and the service writes them with the loopback
// client. In the history mode, only the IncidentReports are in the database.
//
// The specs run the apiservers in process: envtest has no aggregator.
package app
