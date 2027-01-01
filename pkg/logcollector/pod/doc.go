// Package pod builds the pod of a log collection from the pod file, and tells a pod that the API server refuses.
//
// Load reads the pod file at the start, and refuses a field that a v1 Pod does not have. Each revision of an entry
// gets its own pod name, from the UID of the Incident, the entry type and the revision. Over the file, Build sets the
// name, the namespace, the node, the label and a 5-minute deadline, and removes the owners of the file.
//
// At the start, DryRun sends a dry-run create of the pod. A pod that is not valid stops the start. Another refusal
// depends on the cluster, which can change, so the start goes on, and Refused tells it at each collection.
package pod
