// Package app makes the command of the apiserver: the front door of the accelerator health pipeline. Each replica
// serves the same APIs, keeps no state that another replica needs, and runs no controller.
//
// The agents report incidents to the incident gRPC API. A tap handle applies the limit of calls in flight before gRPC
// reads a request. The first interceptor writes the audit event of each call. The next ones authenticate each caller
// with a TokenReview, and authorize it with SubjectAccessReviews for the node of its call. Then they check each
// incident, and apply the rate limits.
//
// At the start, the incident service reads the PipelinePolicies, and the preflight webhook the LifecyclePolicies and
// the ValidationTests. /readyz waits for the entry of the webhook. The circuit breakers stay with the quarantine stage.
//
// In the CRD mode, the service writes the Incidents and the IncidentReports as custom resources. With
// --mongodb-uri-file or --postgresql-uri-file, the apiserver serves them from MongoDB or PostgreSQL as an aggregated
// API server, and the service uses the loopback client.
//
// The specs run the apiservers in process against envtest and the databases, and call them: envtest has no aggregator.
package app
