// Package app makes the apiserver command, the front door of the pipeline. Each replica serves the same APIs, keeps no
// state that another replica needs, and runs no controller.
//
// The command composes two servers that do not know each other: the aggregated API server and the gRPC server. It adds
// the readiness of the gRPC server to /readyz, and a pre-shutdown hook that stops it. It runs both until ctx ends or
// the gRPC server fails. At shutdown, /readyz fails first, then the gRPC server stops, and last the generic server.
// Thus a gRPC call in flight can use the loopback client.
//
// A tap handle limits the gRPC calls in flight. Then interceptors audit, authenticate and authorize each call, check
// each incident and apply rate limits.
//
// At the start, the incident service reads the PipelinePolicies, and the preflight webhook the LifecyclePolicies and
// ValidationTests. The quarantine stage keeps the circuit breakers.
//
// The service reads the Node UID of a new Incident from a Node metadata cache, never live. /readyz waits for the first
// cache list and the webhook entry. The loopback client writes the objects of the database.
//
// The specs run the apiservers in process: envtest has no aggregator.
package app
