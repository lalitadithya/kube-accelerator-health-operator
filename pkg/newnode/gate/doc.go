// Package gate implements the newnodegate controller, which removes the gate taint of a new Node after its
// validation. It has several workers.
//
// The reconciler follows the request that the condition NewNodeValidated names, when it has the UID of the Node.
// After a success, it waits for the readiness criteria, and removes the gate taint with an optimistic lock. Then it
// sets the condition True, or False after a failed or gone request, one time. So a gate taint that someone adds again
// stays. Before that, an error goes into the message of the Unknown condition.
package gate
