// Command health-check-client is a health check for the development environment. A DaemonSet runs it on each worker
// node.
//
// The client watches an annotation of its node. After each change, it reports the incident in the annotation to the
// incident gRPC API of the apiserver. The annotation holds one Incident message of the IncidentServiceV1 API, as JSON.
// With no agent, the client sets the agent health-check-client. With no impact, it reports a fault of its node.
//
// The apiserver does not process an incident with the status INFO, or with "dryRun": true. It refuses a CRITICAL or
// WARNING incident with no recovery step that has an action. Report an incident that needs no remediation as INFO.
//
// The client checks the certificate of the apiserver with the CA bundle of --ca-file. It sends the token of its pod
// from a projected volume. The pod runs on the node that it reports for, as the apiserver requires of a caller that is
// not privileged.
//
// The client reports each annotation value once, and again after a removal of the annotation. The resync of the
// informer after 30 seconds sends a failed report again.
package main
