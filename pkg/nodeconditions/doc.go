// Package nodeconditions implements the node condition controller. It applies the failures of each Incident to
// conditions of the Node with the name of the Incident.
//
// Only the leader runs the controller. The incident service merges the reports into the Incident, so a report costs
// no Node write.
//
// Each type of failure, such as NodeFailed or DeviceDegraded, is one Node condition of the same type. The condition is
// True while a failure of the type is open, and False after the reporters resolve it.
//
// The message names each impacted entity, with its reasons and the first action of its recovery ladder. Each Node
// write goes to each watcher of the Nodes, so a message has at most 1024 bytes.
//
// The Incident is the source of truth, and the controller writes no status in it. Each pass builds the conditions
// from the Incident, and applies them when the Node differs, so it repairs a changed or removed condition. The write
// is a forced server-side apply to the status of the Node, and keeps the conditions of other writers.
//
// The deletion of an Incident removes its conditions, also the open ones. A finalizer keeps the deleted Incident until
// then.
package nodeconditions
