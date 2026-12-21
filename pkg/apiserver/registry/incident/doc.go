// Package incident serves the Incidents of the pipeline as the resource incidents of the API of the apiserver, and
// their status as the subresource incidents/status.
//
// It serves the Go types of the CRD in the group of the apiserver, with the semantics of the CRD: server-side apply,
// the status subresource, finalizers, the generation and watch. The generic registry of k8s.io/apiserver serves them
// over a storage.Interface. The RESTOptions select the storage.Interface, so a new backend needs no change here.
//
// Each method of a strategy ports the method of the same name of the strategies of a custom resource. A write of the
// resource keeps the status, and a write of the status keeps the metadata and the spec. A change of the spec, and the
// first delete of an Incident with finalizers, increment the generation. The apiserver checks the name, and the spec
// with ValidateIncidentSpec for the writer of the request: the loopback user, the incident controller, or a user. It
// does not check the OpenAPI schema of the CRD yet.
package incident
