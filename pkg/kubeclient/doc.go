// Package kubeclient holds the shared reads and writes of the objects of the pipeline in the Kubernetes API.
//
// ApplyStatus writes the status of an object with server-side apply. Each controller applies only its own fields, with
// its own field manager, so its writes do not conflict. It never creates an object, because the apply has its UID.
//
// ApplyControlled creates an object that another object controls, such as a request of an Incident. It adopts an
// object of the same owner, and never writes over an object of another owner. When a create finds an object that the
// read missed, it reads again and creates once more.
//
// NodeMergePatch makes a merge patch of only the labels, the annotations, the taints and the cordon of a Node. Thus a
// pruned cache cannot write its gaps over the live Node. A change of the taints or of the cordon carries the
// resourceVersion. VersionedNodeMergePatch puts it in each patch. Thus a patch from a stale Node gets a conflict, and
// the controller runs the pass again.
//
// NewScheme puts the Incidents and the IncidentReports in the API group of the apiserver when it serves them.
package kubeclient
