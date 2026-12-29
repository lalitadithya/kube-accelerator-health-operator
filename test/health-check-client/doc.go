// Command health-check-client is a health check for the development environment, which a DaemonSet runs on each worker
// node.
//
// The client watches an annotation of its node. After each change, it reports the incident of the annotation to the
// incident gRPC API. The annotation holds one Incident message of the IncidentServiceV1 API, as JSON. With no impact,
// the client adds an impact on its node.
//
// The apiserver does not process an incident with the status INFO, or with "dryRun": true. It refuses a CRITICAL or
// WARNING incident with no recovery step that has an action. Report an incident that needs no remediation as INFO.
//
// The client sends the token of its pod, and checks the certificate of the apiserver with the CA bundle of --ca-file.
// A unix target in --address is the socket of the node-agent, which needs no token.
//
// The client reports each annotation value once, and again after a removal of the annotation. gRPC sends a call again
// after UNAVAILABLE. The resync after 30 seconds sends a failed report again, but not a refused report.
//
// With --once, it is a stand-in preflight check: it reports the incident of the annotation and exits 1, or exits 0.
package main
