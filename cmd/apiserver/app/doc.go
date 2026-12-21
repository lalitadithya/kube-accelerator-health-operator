// Package app makes the command of the apiserver: the front door of the accelerator health pipeline. Each replica
// serves the same APIs, keeps no state of its own, and runs no controller.
//
// The knowledge plugins report incidents to the incident gRPC API. Its interceptors authenticate each caller with a
// TokenReview, and authorize it for the node of its call: the node of its token, or of the metadata of a privileged
// caller. Then they check each incident, and apply the primary and the secondary limits. A refused request does not
// get to the next interceptor, so it uses no budget of a node.
//
// The incident service reads the PipelinePolicies at its start. The circuit breakers stay with the quarantine stage.
//
// In the CRD mode, the service writes the Incidents and the IncidentReports as custom resources. With
// --mongodb-uri-file, the apiserver also serves them as an aggregated API server, on MongoDB. The service then writes
// them with the loopback client, so the command makes the generic server first. The gRPC API serves the certificate
// of the secure port: one certificate for both ports.
//
// The specs run the apiservers in process against envtest and MongoDB, and call them directly: envtest has no
// aggregator.
package app
