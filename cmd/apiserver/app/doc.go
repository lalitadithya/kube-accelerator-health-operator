// Package app makes the command of the apiserver: the front door of the accelerator health pipeline. Each replica
// serves the same APIs, keeps no state that another replica needs, and runs no controller.
//
// The knowledge plugins report incidents to the incident gRPC API. Its interceptors authenticate each caller with a
// TokenReview, and authorize it for the node of its call: the node of its token, or of the metadata of a privileged
// caller. Then they check each incident, and apply the primary and the secondary limits. A refused request uses no
// budget of a node.
//
// At the start, the incident service reads the PipelinePolicies, and the preflight webhook the LifecyclePolicies and
// the ValidationTests. /readyz waits for neither the entry nor the ConfigMap cache of the webhook. The circuit breakers
// stay with the quarantine stage.
//
// In the CRD mode, the service writes the Incidents and the IncidentReports as custom resources. With
// --mongodb-uri-file, the apiserver serves them from MongoDB as an aggregated API server, and the service uses the
// loopback client. The gRPC API serves the certificate of the secure port.
//
// The specs run the apiservers in process against envtest and MongoDB, and call them directly: envtest has no
// aggregator.
package app
