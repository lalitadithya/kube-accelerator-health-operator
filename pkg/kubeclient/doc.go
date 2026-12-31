// Package kubeclient holds the shared reads and writes of the objects of the pipeline in the Kubernetes API.
//
// ApplyStatus writes the status of an object with server-side apply, and ApplySpec writes fields of its spec. Each
// writer applies only its own fields, with its own field manager. An apply has the UID, so it never creates an object.
//
// ApplyControlled creates an object that another object controls, such as a request of an Incident. It adopts an
// object of the same owner, and never writes over an object of another owner. When a create finds an object that the
// read missed, it tries again.
//
// VersionedNodeMergePatch makes a merge patch of only the labels, the taints and the cordon of a Node. Thus a pruned
// cache cannot write its gaps over the live Node. Each patch has the resourceVersion of the cached Node. Thus a patch
// from a stale Node gets a conflict, and the controller runs the reconcile again.
//
// NewScheme puts the Incidents and the IncidentReports in the API group of the apiserver when it serves them. An
// APIGroupRoute sends the requests of that group straight to the apiserver, with the token of the client.
package kubeclient
