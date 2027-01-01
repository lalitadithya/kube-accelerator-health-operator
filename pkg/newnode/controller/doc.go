// Package controller implements the newnode controller, which puts the new Nodes into batches. It has one worker,
// because its batches are in memory. The newnodegate controller removes the gate taint after the validation.
//
// A Node with the gate taint and no condition NewNodeValidated is new. Its top NewNode rule and its groupBy label value
// give its batch. A batch ends after the batch period, at 100 nodes, or at once with no period. A rule on the managed
// fields, which no cache keeps, stops the start. So does a test that the validation controller cannot run, or that
// needs more nodes than a batch can have.
//
// At the end, the reconciler reads each member from the cache, and keeps those with their UID and rule. It creates a
// ValidationRequest with the nodes as owners. Each node gets NewNodeValidated Unknown, with a message that starts with
// "Request <name>:". A retry reads the request of the batch and a replaced member from the cache: a lag of the cache
// costs one more retry.
package controller
