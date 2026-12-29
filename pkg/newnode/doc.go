// Package newnode implements the two reconcilers of the new nodes. Each is a controller of its own: newnode with one
// worker, because its batches are in memory, and newnodegate, the gate reconciler, with several workers.
//
// The newnode reconciler puts the new Nodes into batches. A Node with the gate taint and no condition NewNodeValidated
// is new. Its top NewNode rule and its groupBy label value give its batch. A batch ends after the batch period, at 100
// nodes, or at once with no period. A rule on the managed fields, which no cache keeps, stops the start.
//
// At the end, the reconciler reads each member live, and keeps those with their UID and rule. It creates a
// ValidationRequest with the nodes as owners. Each node gets NewNodeValidated Unknown, with a message that starts with
// "Request <name>:".
//
// The gate reconciler follows the request that the condition names, when it has the UID of the Node. After a success,
// it waits for the readiness criteria, and removes the gate taint with an optimistic lock. Then it sets the condition
// True, or False after a failed or gone request, one time. So a gate taint that someone adds again stays. Before that,
// an error goes into the message of the Unknown condition.
package newnode
